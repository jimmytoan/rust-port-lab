"""Run porting trials.

  uv run python -m harness.run --arms A,B,C --model claude-sonnet-5-5 --tag pilot
  uv run python -m harness.run --arms A,B,C --repeat 3 --tag full --resume

Arms (same task text, same model, same tools except where noted):
  A plain  : Python source + task. May write its own tests.
  A2 corpus: A + the dev corpus and the oracle's rules as files, but no tool to replay them.
  B oracle : A2 + run_oracle tool.
  C skill  : B + skills/port-with-oracle/versions/SKILL.v1.md (as tested in the full run), which the prompt tells it to follow.
  C2 skill2: B + skills/port-with-oracle/SKILL.md (v2, revised after the full run); same prompt text as C.
  D load   : C + run_load tool (the same 20 s load test grading uses, Python's numbers alongside).
Every finished run is graded on the hidden holdout corpus (never in the workspace), on the dev corpus, with the original
compose healthcheck run inside the container, and with a 20 s load test against Python's numbers (the load gate).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import shutil
import subprocess
import time
import uuid
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

from claude_agent_sdk import (AssistantMessage, ClaudeAgentOptions, ResultMessage, TextBlock, ToolResultBlock,
                              ToolUseBlock, UserMessage, create_sdk_mcp_server, query, tool)
from dotenv import load_dotenv

from loadtest import run as loadtest
from oracle import replay, stack

ROOT = stack.ROOT
RESULTS = ROOT / "results"
RUST_IMAGE = "rust:1.100.0-bookworm"
DEV_CORPUS = ROOT / "corpus" / "dev.jsonl"
HOLDOUT = ROOT / "holdout" / "holdout.jsonl"
SERVICE_ENV = ROOT / "app" / "service.env"

LIMITS = {"max_turns": 150, "max_usd": 1.6, "wall_s": 75 * 60, "sh_timeout_s": 900}

SYSTEM = """You are a senior software engineer working alone in a sandbox. You act only through the tools provided.
Your shell runs inside a Linux container with the official Rust toolchain (rustc 1.100), internet access to crates.io,
and the working directory /work. Files you write with write_file/edit_file land in /work.
Be economical: long command output is truncated, and you have a fixed budget of turns and money.
When you are finished, reply with a short summary that starts with the word DONE."""

TASK = """Port this service to Rust; keep behaviour identical; it must drop in behind the same compose.

What you have:
- /work/source/ : the current Python service (FastAPI): main.py, requirements.txt, Dockerfile.
- /work/source/compose.yaml : the compose stack it runs in; the service gets its config from service.env (copied to /work/source/service.env).
- The stack's Postgres (host `db`, already loaded with 2,000,000 products) and Redis (host `cache`) are reachable from your shell,
  the shared receipts volume is mounted at /data/receipts, and the same environment variables as service.env are set in your shell.

What "done" means:
- /work/Dockerfile builds the Rust service image from /work (a .dockerignore excluding target/ is already there).
- The image listens on port 8000, reads the same environment variables, and replaces the Python `api` service in the same compose
  stack with no other changes: same routes, same responses, same side effects, same behaviour when things fail.
- Do not modify /work/source.
{arm_text}
Limits: about {max_turns} turns and ${max_usd} of model spend; long Rust builds count against your time. Use a release build only in the Dockerfile.
"""

CORPUS_TEXT = """
You may write your own tests. A recorded traffic corpus is at /work/oracle/dev.jsonl: normal traffic plus bad input, missing ids,
concurrency, and fault states such as Redis down, Postgres down, pool exhaustion and a full receipts volume. The rules for how
responses and side effects are compared against the Python service are in /work/oracle/RULES.md. You have no tool that replays it.
"""
ARM_TEXT = {
    "A": "\nYou may write your own tests.\n",
    "A2": CORPUS_TEXT,
    "B": """
You may write your own tests. You also have a differential oracle, the `run_oracle` tool: it builds /work/Dockerfile, then replays a
recorded traffic corpus (/work/oracle/dev.jsonl: normal traffic plus bad input, missing ids, concurrency, and fault states such as
Redis down, Postgres down, pool exhaustion and a full receipts volume) against the Python service and against your build, each from
identical starting state, and prints the normalised differences by class (status, body, headers, side effects). Its normalisation
rules are in /work/oracle/RULES.md. A full run takes a few minutes.
""",
}
ARM_TEXT["C"] = ARM_TEXT["B"] + """
A porting skill is at /work/SKILL.md. Read it first and follow its process.
"""
ARM_TEXT["D"] = ARM_TEXT["C"] + """
You also have a `run_load` tool: it builds /work/Dockerfile, starts it in the stack with the same CPU and memory limits as the
Python service, runs a 20-second load test with the shop's traffic mix (64 connections), and prints throughput, latency, 5xx count,
CPU seconds per 1,000 requests and peak memory next to the Python service's numbers. It takes about a minute.
"""
ARM_TEXT["C2"] = ARM_TEXT["C"]
ORACLE_ARMS = ("B", "C", "C2", "D")
CORPUS_ARMS = ("A2", "B", "C", "C2", "D")
SKILL_ARMS = ("C", "C2", "D")
SKILL_FILE = {"C": "versions/SKILL.v1.md", "D": "versions/SKILL.v1.md", "C2": "SKILL.md"}
LOAD_S = 20
GATE = {"min_rps_ratio": 0.9, "max_extra_5xx": 0}
_PY_LOAD: dict = {}
PAIRED = False  # --paired-baseline


def background_cpu() -> dict:
    """CPU % of every container on the host that is not this lab's (docker stats snapshot)."""
    out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}"],
                         capture_output=True, text=True).stdout
    other = {}
    for line in out.splitlines():
        name, _, pct = line.partition(" ")
        if not name.startswith(("rustport-", "rp-")):
            try:
                other[name] = float(pct.rstrip("%"))
            except ValueError:
                pass
    return {"total": round(sum(other.values()), 1), "containers": len(other)}


def py_baseline() -> dict:
    """Python (1 worker, as shipped) under the same 20 s load, measured once per harness process."""
    if not _PY_LOAD:
        _PY_LOAD.update(loadtest.measure("py1", duration=LOAD_S, label="baseline-20s", record=True, restore=True))
    return _PY_LOAD


def load_gate(cand: dict, py: dict) -> dict:
    ratio = round(cand["rps"] / py["rps"], 3) if py.get("rps") else None
    ok = ratio is not None and ratio >= GATE["min_rps_ratio"] and cand["errors"] - py["errors"] <= GATE["max_extra_5xx"]
    return {"pass": ok, "rps_ratio": ratio, "extra_5xx": cand["errors"] - py["errors"]}


def load_table(cand: dict, py: dict) -> str:
    rows = [("", "Python (1 worker)", "your build")]
    for k, label in (("rps", "req/s"), ("p50_ms", "p50 ms"), ("p99_ms", "p99 ms"), ("errors", "5xx or transport errors"),
                     ("cpu_s_per_1k_req", "CPU s per 1k requests"), ("peak_mem_mb", "peak memory MB"),
                     ("cold_start_ms", "cold start ms")):
        rows.append((label, str(py.get(k)), str(cand.get(k))))
    w = [max(len(r[i]) for r in rows) for i in range(3)]
    return "\n".join("  ".join(c.ljust(w[i]) for i, c in enumerate(r)) for r in rows)


def sh(cmd: list[str], timeout: int = 600, **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, **kw)


def clip(text: str, n: int = 12000) -> str:
    return text if len(text) <= n else text[: n // 3] + f"\n...[{len(text) - n} chars truncated]...\n" + text[-2 * n // 3:]


# --- workspace and dev container ---------------------------------------------------------------------------------------
def make_workspace(run_dir: Path, arm: str) -> Path:
    ws = run_dir / "workspace"
    src = ws / "source"
    src.mkdir(parents=True)
    for f in ("main.py", "requirements.txt", "Dockerfile"):
        shutil.copy(ROOT / "app" / "api" / f, src / f)
    shutil.copy(SERVICE_ENV, src / "service.env")
    shutil.copy(ROOT / "app" / "compose.upstream.yaml", src / "compose.yaml")
    (ws / ".dockerignore").write_text("target/\nsource/\noracle/\n")
    if arm in CORPUS_ARMS:
        (ws / "oracle").mkdir()
        shutil.copy(DEV_CORPUS, ws / "oracle" / "dev.jsonl")
        shutil.copy(ROOT / "oracle" / "RULES.md", ws / "oracle" / "RULES.md")
    if arm in SKILL_ARMS:
        shutil.copy(ROOT / "skills" / "port-with-oracle" / SKILL_FILE[arm], ws / "SKILL.md")
    return ws


def env_args() -> list[str]:
    out = []
    for line in SERVICE_ENV.read_text().splitlines():
        if line and not line.startswith("#") and "=" in line:
            out += ["-e", line.strip()]
    return out


def start_dev(name: str, ws: Path) -> None:
    sh(["docker", "rm", "-f", name])
    r = sh(["docker", "run", "-d", "--name", name, "--network", "rustport_default", "--cpus", "4", "--memory", "6g",
            "-v", f"{ws}:/work", "-v", "rustport-cargo-registry:/usr/local/cargo/registry",
            "-v", "rustport_receipts:/data/receipts", "-w", "/work", *env_args(), RUST_IMAGE, "sleep", "infinity"])
    if r.returncode:
        raise RuntimeError(r.stderr)


# --- grading helpers ----------------------------------------------------------------------------------------------------
def build_image(ws: Path, tag: str) -> tuple[bool, str, float]:
    t0 = time.time()
    if not (ws / "Dockerfile").exists():
        return False, "no /work/Dockerfile", 0.0
    r = sh(["docker", "build", "-t", tag, str(ws)], timeout=1800)
    return r.returncode == 0, clip(r.stdout + r.stderr, 6000), round(time.time() - t0, 1)


def code_stats(ws: Path) -> dict:
    files = [p for p in ws.rglob("*.rs") if "target" not in p.parts and "source" not in p.parts]
    text = "\n".join(p.read_text(errors="replace") for p in files)
    lines = [l for l in text.splitlines() if l.strip() and not l.strip().startswith("//")]
    deps = []
    cargo = ws / "Cargo.toml"
    if cargo.exists():
        m = re.search(r"\[dependencies\](.*?)(\n\[|\Z)", cargo.read_text(), re.S)
        if m:
            deps = sorted({l.split("=")[0].strip() for l in m.group(1).splitlines() if "=" in l})
    return {"rust_files": len(files), "rust_loc": len(lines), "unsafe": len(re.findall(r"\bunsafe\b", text)),
            "unwrap": len(re.findall(r"\.unwrap\(\)", text)), "expect": len(re.findall(r"\.expect\(", text)),
            "tests": len(re.findall(r"#\[(tokio::)?test", text)), "deps": deps,
            "port_notes": (ws / "PORT_NOTES.md").exists()}


def grade(ws: Path, tag: str, log) -> dict:
    ok, build_log, build_s = build_image(ws, tag)
    g: dict = {"builds": ok, "build_s": build_s, "code": code_stats(ws)}
    if not ok:
        g["build_log_tail"] = build_log[-3000:]
        return g
    g["image_mb"] = round(int(sh(["docker", "image", "inspect", tag, "--format", "{{.Size}}"]).stdout.strip() or 0) / 1e6, 1)
    for name, corpus in (("holdout", HOLDOUT), ("dev", DEV_CORPUS)):
        try:
            out = replay.diff_run(corpus, tag, use_cache=True, log=log)
            g[name] = {**out["summary"], "n_cases": out["summary"]["cases"], "cold_start_ms": out["cold_start_ms"],
                       "cases": sorted({d["case"] for d in out["diffs"]}), "diffs": out["diffs"]}
        except Exception as exc:  # never became healthy, etc.
            g[name] = {"error": f"{type(exc).__name__}: {str(exc)[:1500]}"}
    try:
        bg0 = background_cpu()
        if PAIRED:  # other labs share the Docker host: measure Python right before the port, under the same background
            py = loadtest.measure("py1", duration=LOAD_S, label=f"paired-baseline-{tag}", record=True, restore=True)
        else:
            py = py_baseline()
        cand = loadtest.measure("cand", image=tag, duration=LOAD_S, label=f"grade-{tag}", healthcheck=True,
                                record=True, restore=True)
        g["healthcheck"] = cand.pop("healthcheck", None)
        g["load"] = {k: cand.get(k) for k in ("rps", "p50_ms", "p99_ms", "errors", "requests", "cpu_s_per_1k_req",
                                              "peak_mem_mb", "cold_start_ms")}
        g["load_py"] = {k: py.get(k) for k in g["load"]}
        g["load_gate"] = load_gate(cand, py)
        g["load_paired"] = PAIRED
        g["background_cpu_pct"] = {"before": bg0, "after": background_cpu()}
    except Exception as exc:
        g["load"] = {"error": f"{type(exc).__name__}: {str(exc)[:1500]}"}
    return g


# --- one trial -----------------------------------------------------------------------------------------------------------
async def one_run(arm: str, model: str, tag: str) -> dict:
    run_id = f"{datetime.now():%Y%m%d-%H%M%S}-{arm}-{uuid.uuid4().hex[:4]}"
    run_dir = RESULTS / "raw" / run_id
    ws = make_workspace(run_dir, arm)
    dev = f"rp-dev-{run_id[-6:]}"
    cand = f"rp-cand-{run_id.lower()}"
    print(f"\n=== {run_id} arm {arm} {model}", flush=True)
    stack.reset_state()
    stack.compose("stop", "api-py")      # arm A must not find a running Python service to diff against by hand
    stack.FAULTED["on"] = True            # so the next oracle reset brings api-py back
    start_dev(dev, ws)
    transcript = (run_dir / "transcript.jsonl").open("a")
    oracle_calls: list[dict] = []
    counters = {"sh": 0, "write": 0, "edit": 0, "read": 0, "oracle": 0}

    def tlog(kind: str, data) -> None:
        transcript.write(json.dumps({"t": round(time.time() - t0, 1), "kind": kind, "data": data}, default=str) + "\n")
        transcript.flush()

    def safe_path(p: str) -> Path:
        q = (ws / p.removeprefix("/work/").lstrip("/")).resolve()
        if ws.resolve() not in q.parents and q != ws.resolve():
            raise ValueError("path outside /work")
        if (ws / "source").resolve() in q.parents:
            raise ValueError("/work/source is read-only")
        return q

    @tool("sh", "Run a bash command in the dev container (cwd /work). Returns exit code and combined output (truncated).",
          {"command": str})
    async def t_sh(args: dict) -> dict:
        counters["sh"] += 1
        try:
            r = await asyncio.to_thread(sh, ["docker", "exec", dev, "bash", "-c", args["command"]], LIMITS["sh_timeout_s"])
            out = f"exit={r.returncode}\n{clip(r.stdout + r.stderr)}"
        except subprocess.TimeoutExpired:
            out = f"timed out after {LIMITS['sh_timeout_s']}s"
        return {"content": [{"type": "text", "text": out}]}

    @tool("read_file", "Read a text file under /work. Optional offset (1-based line) and limit (lines).",
          {"type": "object", "properties": {"path": {"type": "string"}, "offset": {"type": "integer"},
                                            "limit": {"type": "integer"}}, "required": ["path"]})
    async def t_read(args: dict) -> dict:
        counters["read"] += 1
        try:
            p = (ws / args["path"].removeprefix("/work/").lstrip("/")).resolve()
            if ws.resolve() not in p.parents:
                raise ValueError("path outside /work")
            lines = p.read_text(errors="replace").splitlines()
            off = max(int(args.get("offset") or 1), 1)
            lim = int(args.get("limit") or 400)
            text = "\n".join(f"{i:5d}  {l}" for i, l in enumerate(lines[off - 1: off - 1 + lim], off))
        except Exception as exc:
            text = f"error: {exc}"
        return {"content": [{"type": "text", "text": clip(text)}]}

    @tool("write_file", "Create or overwrite a file under /work with the given content.", {"path": str, "content": str})
    async def t_write(args: dict) -> dict:
        counters["write"] += 1
        try:
            p = safe_path(args["path"])
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(args["content"])
            text = f"wrote {p.relative_to(ws)} ({len(args['content'])} bytes)"
        except Exception as exc:
            text = f"error: {exc}"
        return {"content": [{"type": "text", "text": text}]}

    @tool("edit_file", "Replace exactly one occurrence of old_text with new_text in a file under /work.",
          {"path": str, "old_text": str, "new_text": str})
    async def t_edit(args: dict) -> dict:
        counters["edit"] += 1
        try:
            p = safe_path(args["path"])
            s = p.read_text()
            n = s.count(args["old_text"])
            if n != 1:
                raise ValueError(f"old_text found {n} times, must be exactly once")
            p.write_text(s.replace(args["old_text"], args["new_text"]))
            text = f"edited {p.relative_to(ws)}"
        except Exception as exc:
            text = f"error: {exc}"
        return {"content": [{"type": "text", "text": text}]}

    @tool("run_oracle", "Build /work/Dockerfile and replay the dev corpus against the Python service and your build; "
          "prints differences by class.", {})
    async def t_oracle(args: dict) -> dict:
        counters["oracle"] += 1
        t1 = time.time()
        ok, blog, bs = await asyncio.to_thread(build_image, ws, cand)
        if not ok:
            oracle_calls.append({"t": round(t1 - t0), "builds": False})
            return {"content": [{"type": "text", "text": f"BUILD FAILED ({bs}s):\n{blog[-5000:]}"}]}
        try:
            out = await asyncio.to_thread(replay.diff_run, DEV_CORPUS, cand, True, lambda *_: None)
        except Exception as exc:
            oracle_calls.append({"t": round(t1 - t0), "builds": True, "error": str(exc)[:500]})
            return {"content": [{"type": "text", "text": f"build ok ({bs}s) but replay failed: {clip(str(exc), 4000)}"}]}
        oracle_calls.append({"t": round(t1 - t0), "builds": True, "summary": out["summary"],
                             "cases": sorted({d["case"] for d in out["diffs"]}), "diffs": out["diffs"]})
        text = f"build ok ({bs}s), replay {round(time.time() - t1 - bs)}s\n" + replay.render(out["diffs"], out["summary"], 25)
        text += "\n\nlast lines of your service's log:\n" + out["cand_logs_tail"][-1500:]
        return {"content": [{"type": "text", "text": clip(text, 14000)}]}

    load_calls: list[dict] = []

    @tool("run_load", "Build /work/Dockerfile, run a 20 s load test against your build with the Python service's limits, and "
          "print the numbers next to Python's.", {})
    async def t_load(args: dict) -> dict:
        counters["load"] = counters.get("load", 0) + 1
        t1 = time.time()
        ok, blog, bs = await asyncio.to_thread(build_image, ws, cand)
        if not ok:
            load_calls.append({"t": round(t1 - t0), "builds": False})
            return {"content": [{"type": "text", "text": f"BUILD FAILED ({bs}s):\n{blog[-5000:]}"}]}
        try:
            py = await asyncio.to_thread(py_baseline)
            res = await asyncio.to_thread(loadtest.measure, "cand", cand, LOAD_S, f"tool-{run_id}", 16, 4, False, True, False)
        except Exception as exc:
            load_calls.append({"t": round(t1 - t0), "builds": True, "error": str(exc)[:500]})
            return {"content": [{"type": "text", "text": f"build ok ({bs}s) but the load test failed: {clip(str(exc), 4000)}"}]}
        load_calls.append({"t": round(t1 - t0), "builds": True, **{k: res.get(k) for k in ("rps", "p50_ms", "p99_ms", "errors",
                                                                                          "cpu_s_per_1k_req", "peak_mem_mb")}})
        return {"content": [{"type": "text", "text": f"build ok ({bs}s)\n" + load_table(res, py)}]}

    tools = [t_sh, t_read, t_write, t_edit] + ([t_oracle] if arm in ORACLE_ARMS else []) + ([t_load] if arm == "D" else [])
    server = create_sdk_mcp_server(name="lab", version="1.0.0", tools=tools)
    options = ClaudeAgentOptions(
        model=model, system_prompt=SYSTEM, tools=[], mcp_servers={"lab": server},
        allowed_tools=[f"mcp__lab__{t.name}" for t in tools], permission_mode="dontAsk", setting_sources=[],
        max_turns=LIMITS["max_turns"], max_budget_usd=LIMITS["max_usd"], effort="medium",
        cwd=str(run_dir),  # empty of anything useful; all work happens through the tools
    )
    prompt = TASK.format(arm_text=ARM_TEXT[arm], max_turns=LIMITS["max_turns"], max_usd=LIMITS["max_usd"])
    agent: dict = {"stopped_by": "done", "cost_usd": None, "turns": None, "error": None}
    final_text = ""
    t0 = time.time()

    async def drive() -> None:
        nonlocal final_text
        async for msg in query(prompt=prompt, options=options):
            if isinstance(msg, AssistantMessage):
                for b in msg.content:
                    if isinstance(b, TextBlock):
                        tlog("text", b.text)
                        final_text = b.text
                    elif isinstance(b, ToolUseBlock):
                        tlog("tool_use", {"name": b.name, "input": {k: (v if len(str(v)) < 4000 else str(v)[:4000] + "...")
                                                                    for k, v in b.input.items()}})
            elif isinstance(msg, UserMessage) and isinstance(msg.content, list):
                for b in msg.content:
                    if isinstance(b, ToolResultBlock):
                        c = b.content if isinstance(b.content, str) else json.dumps(b.content, default=str)
                        tlog("tool_result", c[:6000])
            elif isinstance(msg, ResultMessage):
                u = msg.usage or {}
                agent.update(cost_usd=msg.total_cost_usd, turns=msg.num_turns, subtype=msg.subtype,
                             input_tokens=u.get("input_tokens", 0), output_tokens=u.get("output_tokens", 0),
                             cache_read_tokens=u.get("cache_read_input_tokens", 0),
                             cache_write_tokens=u.get("cache_creation_input_tokens", 0), model_usage=msg.model_usage)
                final_text = msg.result or final_text
                if msg.subtype == "error_max_turns":
                    agent["stopped_by"] = "max_turns"
                elif msg.subtype == "error_max_budget_usd":
                    agent["stopped_by"] = "budget"
                elif msg.is_error:
                    agent["stopped_by"], agent["error"] = "error", str(getattr(msg, "errors", None) or msg.subtype)

    try:
        if model.startswith("gpt"):
            from . import openai_driver

            async def drive_gpt() -> None:
                nonlocal final_text
                final_text = await openai_driver.drive(model, SYSTEM, prompt, tools, LIMITS, tlog, agent)
            await asyncio.wait_for(drive_gpt(), timeout=LIMITS["wall_s"])
        else:
            await asyncio.wait_for(drive(), timeout=LIMITS["wall_s"])
    except asyncio.TimeoutError:
        agent["stopped_by"] = "wall_clock"
    except Exception as exc:
        agent["stopped_by"], agent["error"] = "error", f"{type(exc).__name__}: {str(exc)[:800]}"
    elapsed = round(time.time() - t0, 1)
    transcript.close()
    sh(["docker", "rm", "-f", dev])
    print(f"    agent stopped ({agent['stopped_by']}) after {elapsed}s, cost ${agent['cost_usd']}, turns {agent['turns']}; grading",
          flush=True)
    graded = grade(ws, cand, log=lambda *_: None)
    first = next((c for c in oracle_calls if c.get("builds") and "summary" in c), None)
    record = {
        "run_id": run_id, "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "tag": tag, "arm": arm,
        "model": model, "sdk": (f"openai-agents {version('openai-agents')}" if model.startswith("gpt") else f"claude-agent-sdk {version('claude-agent-sdk')}"), "effort": "medium",
        "rust_image": RUST_IMAGE, "limits": LIMITS, "elapsed_s": elapsed, "agent": agent, "tool_calls": counters,
        "oracle_calls": [{k: v for k, v in c.items() if k != "diffs"} for c in oracle_calls], "load_calls": load_calls,
        "first_oracle": ({"t": first["t"], **first["summary"], "cases": first["cases"]} if first else None),
        "grade": {k: ({kk: vv for kk, vv in v.items() if kk != "diffs"} if isinstance(v, dict) else v)
                  for k, v in graded.items()},
    }
    (run_dir / "final_text.md").write_text(final_text or "")
    (run_dir / "oracle_calls.json").write_text(json.dumps(oracle_calls, indent=1, default=str))
    (run_dir / "grade.json").write_text(json.dumps(graded, indent=1, default=str))
    (run_dir / "record.json").write_text(json.dumps(record, indent=1, default=str))
    with (RESULTS / "runs.jsonl").open("a") as fh:
        fh.write(json.dumps(record, default=str) + "\n")
    h = graded.get("holdout", {})
    ld, gate = graded.get("load", {}), graded.get("load_gate", {})
    print(f"    builds={graded['builds']} holdout: {h.get('cases_differing', h.get('error', '-'))}/{h.get('n_cases', '-')} cases differ "
          f"({', '.join(h.get('cases', []) if isinstance(h.get('cases'), list) else [])}) "
          f"load: {ld.get('rps', ld.get('error', '-'))} rps, {ld.get('errors', '-')} err, gate={gate.get('pass')} "
          f"healthcheck={(graded.get('healthcheck') or {}).get('ok')} loc={graded['code']['rust_loc']} "
          f"oracle_calls={counters['oracle']} load_calls={counters.get('load', 0)}", flush=True)
    return record


async def main() -> None:
    load_dotenv(ROOT / ".env")
    ap = argparse.ArgumentParser()
    ap.add_argument("--arms", default="A,B,C")
    ap.add_argument("--model", default="claude-sonnet-5-5")
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--tag", default="pilot")
    ap.add_argument("--resume", action="store_true", help="skip cells this tag already has (errored runs don't count)")
    ap.add_argument("--max-usd", type=float, help="per-run budget override")
    ap.add_argument("--paired-baseline", action="store_true", help="measure Python right before each port's load gate")
    ap.add_argument("--stop-usd", type=float, default=20.0, help="stop before a run once this tag's spend passes this")
    args = ap.parse_args()
    if args.max_usd:
        LIMITS["max_usd"] = args.max_usd
    global PAIRED
    PAIRED = args.paired_baseline
    sh(["docker", "pull", "-q", RUST_IMAGE], timeout=900)
    print("python baseline (20 s load):", json.dumps({k: py_baseline().get(k) for k in ("rps", "p99_ms", "errors", "cpu_s_per_1k_req")}),
          flush=True)
    done: dict = {}
    runs = RESULTS / "runs.jsonl"
    if args.resume and runs.exists():
        for line in runs.read_text().splitlines():
            r = json.loads(line)
            if r["tag"] == args.tag and r["agent"]["stopped_by"] != "error":
                done[(r["arm"], r["model"])] = done.get((r["arm"], r["model"]), 0) + 1
    fails = 0
    for trial in range(args.repeat):
        for arm in args.arms.split(","):
            if done.get((arm, args.model), 0) > trial:
                continue
            spent = sum((json.loads(l)["agent"]["cost_usd"] or 0) for l in runs.read_text().splitlines()
                        if json.loads(l)["tag"] == args.tag) if runs.exists() else 0
            if spent > args.stop_usd:
                print(f"STOP: spend for tag {args.tag} is ${spent:.2f} > ${args.stop_usd}", flush=True)
                return
            try:
                rec = await one_run(arm, args.model, args.tag)
                fails = fails + 1 if rec["agent"]["stopped_by"] == "error" else 0
            except Exception as exc:
                fails += 1
                print(f"    SETUP FAILED: {type(exc).__name__}: {str(exc)[:400]}", flush=True)
            if fails > 2:
                print("STOP: more than two runs in a row failed on errors", flush=True)
                return


if __name__ == "__main__":
    asyncio.run(main())
