"""Control of the shared docker compose stack: reset state, start/stop targets, inject faults, snapshot side effects."""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from pathlib import Path

import httpx
import psycopg
import redis

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "app" / "compose.yaml")]
DB_DSN = "host=127.0.0.1 port=15432 dbname=shop user=shop password=shop connect_timeout=2"
REDIS_URL = "redis://127.0.0.1:16379/0"
PORTS = {"py": 18001, "cand": 18002}
SERVICE = {"py": "api-py", "cand": "api-cand"}
HELPER = "rustport-api-py-1"  # always-running container that mounts the receipts volume
RUNTIME_DIR = ROOT / "runtime"


def sh(cmd: list[str], env: dict | None = None, check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess:
    full_env = {**os.environ, **(env or {})}
    return subprocess.run(cmd, env=full_env, check=check, capture_output=True, text=True, timeout=timeout)


def compose(*args: str, cand_image: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
    env = {"CAND_IMAGE": cand_image} if cand_image else {}
    return sh(COMPOSE + ["--profile", "cand"] + list(args) if cand_image else COMPOSE + list(args), env=env, check=check)


def rds() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=3, socket_connect_timeout=2)


def wait_db(timeout: float = 90) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            with psycopg.connect(DB_DSN) as c:
                c.execute("SELECT 1")
            return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("db did not come back")


def wait_cache(timeout: float = 30) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            if rds().ping():
                return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("cache did not come back")


FAULTED = {"on": True}  # set by any fault action; the next reset then restores the whole stack


def ensure_deps_up() -> None:
    """Undo any fault a previous case may have left behind."""
    if not FAULTED["on"]:
        return
    sh(["docker", "unpause", "rustport-db-1"], check=False)
    compose("up", "-d", "db", "cache", "api-py")
    wait_db()
    wait_cache()
    FAULTED["on"] = False


def reset_state() -> None:
    """Identical starting state for every case: empty Redis, no orders, empty receipts volume, default limits."""
    ensure_deps_up()
    r = rds()
    r.flushall()
    r.config_set("maxmemory", "64mb")
    with psycopg.connect(DB_DSN, autocommit=True) as c:
        c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'oracle-lock'")
        c.execute("TRUNCATE orders")
    sh(["docker", "exec", HELPER, "sh", "-c", "rm -rf /data/receipts/* /data/receipts/.[!.]* 2>/dev/null; true"])


def start_target(target: str, cand_image: str | None, timeout: float = 90) -> float:
    """(Re)start the target API so in-process state (metrics, pools) is fresh. Returns ms until /health answered."""
    t0 = time.time()
    if target == "py":
        compose("up", "-d", "--force-recreate", "--no-deps", "api-py")
    else:
        compose("up", "-d", "--force-recreate", "--no-deps", "api-cand", cand_image=cand_image)
    url = f"http://127.0.0.1:{PORTS[target]}/health"
    end = t0 + timeout
    while time.time() < end:
        try:
            if httpx.get(url, timeout=1).status_code == 200:
                return round((time.time() - t0) * 1000)
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    logs = compose("logs", "--tail", "40", SERVICE[target], cand_image=cand_image, check=False).stdout
    raise RuntimeError(f"target {target} never became healthy. Last logs:\n{logs[-3000:]}")


def stop_target(target: str, cand_image: str | None) -> None:
    if target == "cand":
        compose("rm", "-sf", "api-cand", cand_image=cand_image, check=False)


def target_logs(target: str, cand_image: str | None, tail: int = 60) -> str:
    return compose("logs", "--no-color", "--tail", str(tail), SERVICE[target], cand_image=cand_image, check=False).stdout


# --- fault and setup actions ---------------------------------------------------------------------------------------
_lock_threads: list[threading.Thread] = []


def _hold_lock(hold_s: float, ready: threading.Event) -> None:
    with psycopg.connect(DB_DSN + " application_name=oracle-lock") as c:
        c.execute("LOCK TABLE products IN ACCESS EXCLUSIVE MODE")
        ready.set()
        time.sleep(hold_s)
        c.rollback()


def _helper_exec(script: str, stdin: str | None = None) -> None:
    subprocess.run(["docker", "exec", "-i", HELPER, "sh", "-c", script], input=stdin, text=True, check=True,
                   capture_output=True, timeout=30)


def do_action(a: dict, vars: dict) -> None:
    kind = a["do"]
    if kind in ("db_stop", "db_pause", "cache_stop"):
        FAULTED["on"] = True
    sub = lambda s: s.format(**vars) if isinstance(s, str) else s  # noqa: E731
    if kind == "db_stop":
        compose("stop", "db")
    elif kind == "db_start":
        compose("start", "db")
        wait_db()
    elif kind == "db_pause":
        sh(["docker", "pause", "rustport-db-1"])
    elif kind == "db_unpause":
        sh(["docker", "unpause", "rustport-db-1"])
    elif kind == "cache_stop":
        compose("stop", "cache")
    elif kind == "cache_start":
        compose("start", "cache")
        wait_cache()
    elif kind == "redis":
        rds().execute_command(*[sub(x) for x in a["cmd"]])
    elif kind == "sql":
        with psycopg.connect(DB_DSN, autocommit=True) as c:
            c.execute(a["q"])
    elif kind == "lock_products":
        ready = threading.Event()
        t = threading.Thread(target=_hold_lock, args=(a.get("hold_s", 5), ready), daemon=True)
        t.start()
        ready.wait(10)
        _lock_threads.append(t)
    elif kind == "wait_locks":
        for t in _lock_threads:
            t.join(30)
        _lock_threads.clear()
    elif kind == "receipt_write":
        _helper_exec(f"cat > '/data/receipts/{sub(a['name'])}'", stdin=sub(a["content"]))
    elif kind == "receipt_mkdir":
        _helper_exec(f"mkdir -p '/data/receipts/{sub(a['name'])}'")
    elif kind == "fill_receipts":
        _helper_exec("dd if=/dev/zero of=/data/receipts/.filler bs=1M count=16 2>/dev/null; true")
    elif kind == "unfill_receipts":
        _helper_exec("rm -f /data/receipts/.filler")
    elif kind == "drain":
        drain(a.get("timeout_s", 20))
    elif kind == "sleep":
        time.sleep(a["s"])
    else:
        raise ValueError(f"unknown action {kind}")


def drain(timeout_s: float) -> None:
    """Run the (unchanged, Python) worker until the order queue is empty, then stop it."""
    compose("--profile", "worker", "up", "-d", "--no-deps", "worker")
    r = rds()
    end = time.time() + timeout_s
    time.sleep(1.0)
    while time.time() < end:
        try:
            if r.llen("orders") == 0 and r.llen("orders:processing") == 0:
                break
        except Exception:
            pass
        time.sleep(0.3)
    time.sleep(0.5)
    compose("--profile", "worker", "stop", "worker")


# --- side-effect snapshot -------------------------------------------------------------------------------------------
def _maybe_json(s: str):
    try:
        return json.loads(s)
    except Exception:
        return s


def snapshot() -> dict:
    out: dict = {}
    try:
        r = rds()
        keys = sorted(r.keys("*"))
        red = {}
        for k in keys:
            t = r.type(k)
            ttl = r.ttl(k)
            if t == "hash":
                v = {f: _maybe_json(x) for f, x in sorted(r.hgetall(k).items())}
            elif t == "list":
                v = [_maybe_json(x) for x in r.lrange(k, 0, -1)]
            elif t == "string":
                v = _maybe_json(r.get(k))
            else:
                v = f"<{t}>"
            red[k] = {"type": t, "value": v, "ttl": "none" if ttl == -1 else "set"}
        out["redis"] = red
    except Exception as exc:
        out["redis"] = f"unavailable: {type(exc).__name__}"
    try:
        with psycopg.connect(DB_DSN) as c:
            rows = c.execute("SELECT id, user_id, items, total::text FROM orders ORDER BY id").fetchall()
        out["orders"] = [list(r) for r in rows]
    except Exception as exc:
        out["orders"] = f"unavailable: {type(exc).__name__}"
    res = subprocess.run(["docker", "exec", HELPER, "sh", "-c",
                          "cd /data/receipts && for f in *; do [ -f \"$f\" ] && printf '%s\\0' \"$f\" && cat \"$f\" && printf '\\0'; done; true"],
                         capture_output=True, text=True, timeout=30)
    parts = res.stdout.split("\0")
    out["receipts"] = {parts[i]: parts[i + 1] for i in range(0, len(parts) - 1, 2)}
    return out
