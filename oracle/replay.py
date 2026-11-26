"""Differential oracle: replay a corpus against the Python service and a candidate, from identical state, and diff.

  uv run python -m oracle.replay --corpus corpus/dev.jsonl --cand-image rustport-api-py      # Python vs Python
  uv run python -m oracle.replay --corpus corpus/dev.jsonl --cand-image my-rust-port --json out.json
  uv run python -m oracle.replay --corpus corpus/dev.jsonl --record corpus/dev.recorded.jsonl  # Python only

Corpus format (JSONL, one case per line):
  {"id": "cart-roundtrip", "group": "cart", "steps": [ STEP, ... ], "finally": [ ACTION, ... ], "unordered": false}
  STEP   = {"req": REQ} | {"concurrent": [REQ, ...]} | ACTION
  REQ    = {"method": "POST", "path": "/cart/{user}", "json": {...} | "body": "raw", "headers": {...},
            "capture": {"oid": "id"}, "timeout": 10}
  ACTION = {"do": "db_stop" | "db_start" | "cache_stop" | "redis" | "sql" | "lock_products" | "drain" | ...}
Every case starts from reset state; side effects (Redis, orders table, receipt files) are snapshotted after it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

from . import normalise as N
from . import stack

RUNTIME = stack.ROOT / "runtime"
CLASSES = ("status", "body", "headers", "side_effects", "transport")


def load_corpus(path: Path) -> list[dict]:
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip() and not l.startswith("//")]


def _send(client: httpx.Client, req: dict, vars: dict) -> dict:
    path = req["path"].format(**vars)
    kw: dict = {"headers": req.get("headers") or {}, "timeout": req.get("timeout", 10)}
    if "json" in req:
        kw["json"] = req["json"]
    elif "body" in req:
        kw["content"] = req["body"].encode()
    t0 = time.perf_counter()
    try:
        r = client.request(req["method"], path, **kw)
    except httpx.TimeoutException:
        return {"status": "ERR:timeout", "headers": {}, "body": None, "ms": round((time.perf_counter() - t0) * 1000)}
    except httpx.HTTPError as exc:
        return {"status": f"ERR:{type(exc).__name__}", "headers": {}, "body": None,
                "ms": round((time.perf_counter() - t0) * 1000)}
    ct = r.headers.get("content-type", "")
    body: object = r.text
    if "json" in ct:
        try:
            body = r.json()
        except ValueError:
            pass
    return {"status": r.status_code, "headers": {k.lower(): v for k, v in r.headers.items()}, "body": body,
            "ms": round((time.perf_counter() - t0) * 1000)}


def run_case(client: httpx.Client, case: dict) -> dict:
    stack.reset_state()
    vars: dict = {}
    steps_out: list = []
    error = None
    try:
        for step in case["steps"]:
            if "do" in step:
                stack.do_action(step, vars)
            elif "req" in step:
                resp = _send(client, step["req"], vars)
                steps_out.append({"label": f"{step['req']['method']} {step['req']['path']}", "path": step["req"]["path"],
                                  "resp": resp})
                for name, key in (step["req"].get("capture") or {}).items():
                    vars[name] = resp["body"].get(key, "MISSING") if isinstance(resp["body"], dict) else "MISSING"
            elif "concurrent" in step:
                reqs = step["concurrent"]
                with ThreadPoolExecutor(len(reqs)) as ex:
                    resps = list(ex.map(lambda q: _send(client, q, vars), reqs))
                steps_out.append({"label": f"concurrent x{len(reqs)} {reqs[0]['method']} {reqs[0]['path']}",
                                  "path": reqs[0]["path"], "group": resps})
    except Exception as exc:  # a broken harness action must not be mistaken for a service difference
        error = f"{type(exc).__name__}: {exc}"
    finally:
        for a in case.get("finally", []):
            try:
                stack.do_action(a, vars)
            except Exception as exc:
                error = error or f"finally {a['do']}: {exc}"
        stack.do_action({"do": "wait_locks"}, vars)
    snap = stack.snapshot()
    seen: set = set()
    N.uuids([s.get("resp") or s.get("group") for s in steps_out], seen)
    N.uuids(snap, seen)
    return {"id": case["id"], "group": case.get("group", ""), "steps": steps_out, "snapshot": snap,
            "uuid_count": len(seen), "harness_error": error}


def run_corpus(corpus: list[dict], target: str, cand_image: str | None, log=print) -> dict:
    stack.reset_state()
    cold_ms = stack.start_target(target, cand_image)
    log(f"[oracle] {target}: healthy after {cold_ms} ms; replaying {len(corpus)} cases")
    out = []
    # R6: every request goes on a fresh TCP connection (no keep-alive), so connection reuse is never compared.
    limits = httpx.Limits(max_keepalive_connections=0)
    with httpx.Client(base_url=f"http://127.0.0.1:{stack.PORTS[target]}", limits=limits) as client:
        for i, case in enumerate(corpus, 1):
            if case.get("fresh_target"):  # e.g. /metrics cases: in-process counters start from zero
                stack.reset_state()
                stack.start_target(target, cand_image)
            res = run_case(client, case)
            if res["harness_error"]:
                log(f"[oracle]   harness error in {case['id']}: {res['harness_error']}")
            out.append(res)
    logs = stack.target_logs(target, cand_image)
    return {"target": target, "cold_start_ms": cold_ms, "cases": out, "logs_tail": logs[-4000:]}


# --- comparison -------------------------------------------------------------------------------------------------------
def _norm_resp(path: str, resp: dict) -> dict:
    return N.response(path, resp)


def _key(d) -> str:
    return json.dumps(d, sort_keys=True, default=str)


def compare(exp: dict, got: dict, corpus: list[dict]) -> list[dict]:
    meta = {c["id"]: c for c in corpus}
    diffs: list[dict] = []
    for e, g in zip(exp["cases"], got["cases"]):
        cid = e["id"]
        add = lambda cls, step, ev, gv: diffs.append(  # noqa: E731
            {"case": cid, "group": e["group"], "step": step, "class": cls, "expected": ev, "got": gv})
        if e["harness_error"] or g["harness_error"]:
            add("harness", None, e["harness_error"], g["harness_error"])
            continue
        for i, (es, gs) in enumerate(zip(e["steps"], g["steps"])):
            label = f"{i}: {es['label']}"
            if "resp" in es:
                en, gn = _norm_resp(es["path"], es["resp"]), _norm_resp(gs["path"], gs["resp"])
                if isinstance(gn["status"], str) and gn["status"] != en["status"]:
                    add("transport", label, en["status"], gn["status"])
                    continue
                if en["status"] != gn["status"]:
                    add("status", label, en["status"], gn["status"])
                if en["headers"] != gn["headers"]:
                    add("headers", label, en["headers"], gn["headers"])
                if en["body"] != gn["body"]:
                    add("body", label, en["body"], gn["body"])
            else:  # R5: concurrent group, compared as a multiset
                en = [_norm_resp(es["path"], r) for r in es["group"]]
                gn = [_norm_resp(gs["path"], r) for r in gs["group"]]
                for cls, pick in (("transport", lambda r: r["status"] if isinstance(r["status"], str) else "ok"),
                                  ("status", lambda r: r["status"]), ("headers", lambda r: r["headers"]),
                                  ("body", lambda r: r["body"])):
                    ec, gc = Counter(_key(pick(r)) for r in en), Counter(_key(pick(r)) for r in gn)
                    if ec != gc:
                        add(cls, label, dict(ec), dict(gc))
                        break
        unordered = meta.get(cid, {}).get("unordered", False)
        es_, gs_ = N.side_effects(e["snapshot"], unordered), N.side_effects(g["snapshot"], unordered)
        for part in ("redis", "orders", "receipts"):
            if es_.get(part) != gs_.get(part):
                add("side_effects", f"after case: {part}", es_.get(part), gs_.get(part))
        if e["uuid_count"] != g["uuid_count"]:
            add("side_effects", "after case: distinct uuids", e["uuid_count"], g["uuid_count"])
    return diffs


def summarise(diffs: list[dict], n_cases: int) -> dict:
    by_class = Counter(d["class"] for d in diffs)
    cases_with = len({d["case"] for d in diffs if d["class"] != "harness"})
    return {"cases": n_cases, "cases_differing": cases_with, "diffs": len(diffs),
            "by_class": {c: by_class.get(c, 0) for c in CLASSES + ("harness",)}}


def _short(v, n=300) -> str:
    s = json.dumps(v, default=str) if not isinstance(v, str) else repr(v)
    return s if len(s) <= n else s[:n] + "...(truncated)"


def render(diffs: list[dict], summary: dict, max_show: int = 40) -> str:
    lines = [f"ORACLE: {summary['cases']} cases, {summary['cases_differing']} differ, {summary['diffs']} diffs "
             + " ".join(f"{k}={v}" for k, v in summary["by_class"].items())]
    for d in diffs[:max_show]:
        lines.append(f"- [{d['class']}] {d['case']} / {d['step']}\n    python: {_short(d['expected'])}\n    yours:  {_short(d['got'])}")
    if len(diffs) > max_show:
        lines.append(f"... {len(diffs) - max_show} more diffs not shown")
    return "\n".join(lines)


def python_results(corpus_path: Path, corpus: list[dict], use_cache: bool, log=print) -> dict:
    key = hashlib.sha256(corpus_path.read_bytes() + (stack.ROOT / "app/api/main.py").read_bytes()).hexdigest()[:16]
    cache = RUNTIME / "pycache" / f"{corpus_path.stem}-{key}.json"
    if use_cache and cache.exists():
        return json.loads(cache.read_text())
    res = run_corpus(corpus, "py", None, log=log)
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps(res, default=str))
    return res


def diff_run(corpus_path: Path, cand_image: str, use_cache: bool = False, log=print) -> dict:
    corpus = load_corpus(corpus_path)
    exp = python_results(corpus_path, corpus, use_cache, log=log)
    try:
        got = run_corpus(corpus, "cand", cand_image, log=log)
    finally:
        stack.stop_target("cand", cand_image)
        stack.reset_state()
    diffs = compare(exp, got, corpus)
    return {"summary": summarise(diffs, len(corpus)), "diffs": diffs, "cold_start_ms": got["cold_start_ms"],
            "cand_logs_tail": got["logs_tail"]}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpus", required=True, type=Path)
    ap.add_argument("--cand-image")
    ap.add_argument("--record", type=Path, help="Python only: write requests with recorded responses")
    ap.add_argument("--py-cache", action="store_true", help="reuse a cached Python replay of this corpus")
    ap.add_argument("--json", type=Path)
    ap.add_argument("--max-show", type=int, default=40)
    args = ap.parse_args()
    corpus = load_corpus(args.corpus)
    if args.record:
        res = run_corpus(corpus, "py", None)
        with args.record.open("w") as fh:
            for case, r in zip(corpus, res["cases"]):
                fh.write(json.dumps({**case, "recorded": {"steps": r["steps"], "snapshot": r["snapshot"]}}, default=str) + "\n")
        print(f"recorded {len(corpus)} cases to {args.record}")
        return
    out = diff_run(args.corpus, args.cand_image, args.py_cache)
    print(render(out["diffs"], out["summary"], args.max_show))
    if args.json:
        args.json.write_text(json.dumps(out, indent=1, default=str))
    sys.exit(0 if out["summary"]["diffs"] == 0 else 1)


if __name__ == "__main__":
    main()
