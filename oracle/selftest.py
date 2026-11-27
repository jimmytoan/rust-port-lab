"""Oracle self-test, no model calls.

  uv run python -m oracle.selftest            # Python-vs-Python on dev + holdout, then every planted bug on dev
  uv run python -m oracle.selftest --quick    # skip the holdout PvP

Pass = 0 diffs Python-vs-Python on both corpora, and every DEV mutant produces at least one diff on the dev corpus.
HOLDOUT-only mutants are expected to pass dev silently and be caught by the holdout: they show what the holdout adds.
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from pathlib import Path

from . import replay, stack

API = stack.ROOT / "app" / "api"
OUT = stack.ROOT / "results" / "selftest.json"

# (name, what kind of bug, old text, new text, corpus expected to catch it)
MUTANTS = [
    ("order-status-200", "wrong status code", '@app.post("/orders", status_code=202)', '@app.post("/orders", status_code=200)', "dev"),
    ("receipt-content-type", "wrong header", "        return fh.read()",
     '        return PlainTextResponse(fh.read(), media_type="application/octet-stream")', "dev"),
    ("products-limit-19", "off-by-one", "ORDER BY price LIMIT 20", "ORDER BY price LIMIT 19", "dev"),
    ("pool-timeout-500", "error path: status", 'return JSONResponse({"error": "database busy"}, status_code=503)',
     'return JSONResponse({"error": "database busy"}, status_code=500)', "dev"),
    ("redis-error-body", "error path: body", 'JSONResponse({"error": "cache error"}, status_code=500)',
     'JSONResponse({"error": "redis error"}, status_code=500)', "dev"),
    ("cart-no-ttl", "side effect: Redis TTL", '    rds.expire(f"cart:{user}", 3600)\n', "", "dev"),
    ("queue-extra-field", "side effect: queue payload",
     'order = {"id": str(uuid.uuid4()), "user_id": body["user_id"], "items": body["items"]}',
     'order = {"id": str(uuid.uuid4()), "user_id": body["user_id"], "items": body["items"], "status": "queued"}', "dev"),
    ("missing-product-200", "missing 404", "        raise HTTPException(404)\n    return {\"id\": row[0]",
     "        return None\n    return {\"id\": row[0]", "dev"),
    ("pool-wait-30s", "error path: pool config", "timeout=POOL_TIMEOUT, open=False", "timeout=30, open=False", "dev"),
    ("cart-raw-strings", "body shape", "return {k: json.loads(v) for k, v in", "return {k: v for k, v in", "dev"),
    ("generic-500-body", "error path: body", 'return JSONResponse({"error": "internal error"}, status_code=500)',
     'return JSONResponse({"detail": "Internal Server Error"}, status_code=500)', "dev"),
    ("default-category", "default value", 'def products(category: str = "cat-1"):', 'def products(category: str = "cat-0"):', "dev"),
    ("user-id-coerced", "type coercion (only numeric ids)", '"user_id": body["user_id"], "items": body["items"]}',
     '"user_id": str(body["user_id"]), "items": body["items"]}', "holdout"),
    # added after the pilot: arm B's port sorted on a text cast; only the v2 sparse-category case can see it
    ("order-by-text", "sort on text cast (only prices >= 10)", "ORDER BY price LIMIT 20", "ORDER BY price::text LIMIT 20", "holdout"),
]


def build_mutant(name: str, old: str, new: str) -> str:
    src = (API / "main.py").read_text()
    assert src.count(old) == 1, f"mutant {name}: pattern must match exactly once"
    d = stack.RUNTIME_DIR / "mutants" / name
    if d.exists():
        shutil.rmtree(d)
    shutil.copytree(API, d)
    (d / "main.py").write_text(src.replace(old, new))
    tag = f"rustport-mut-{name}"
    stack.sh(["docker", "build", "-q", "-t", tag, str(d)])
    return tag


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--only", help="comma-separated mutant names")
    args = ap.parse_args()
    dev = stack.ROOT / "corpus" / "dev.jsonl"
    hold = stack.ROOT / "holdout" / "holdout.jsonl"
    report: dict = {"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "pvp": {}, "mutants": []}
    ok = True

    if not args.only:
        corpora = [dev] if args.quick else [dev, hold]
        for c in corpora:
            t0 = time.time()
            out = replay.diff_run(c, "rustport-api-py", use_cache=False)  # fresh Python baseline: proves determinism
            report["pvp"][c.stem] = {**out["summary"], "seconds": round(time.time() - t0)}
            print(f"PvP {c.stem}: {out['summary']}")
            if out["summary"]["diffs"]:
                ok = False
                print(replay.render(out["diffs"], out["summary"], 20))

    for name, kind, old, new, expect in MUTANTS:
        if args.only and name not in args.only.split(","):
            continue
        tag = build_mutant(name, old, new)
        row = {"name": name, "kind": kind, "expected_catch": expect}
        for c in ([dev, hold] if expect == "holdout" else [dev]):
            out = replay.diff_run(c, tag, use_cache=True)
            row[c.stem] = {"diffs": out["summary"]["diffs"], "by_class": out["summary"]["by_class"],
                           "cases": sorted({d["case"] for d in out["diffs"]})}
        caught = row[expect]["diffs"] > 0
        row["caught"] = caught
        if expect == "holdout":
            row["silent_on_dev"] = row["dev"]["diffs"] == 0
        ok &= caught
        report["mutants"].append(row)
        print(f"mutant {name:22s} {kind:34s} caught={caught} " + json.dumps({k: v for k, v in row.items() if k in ('dev', 'holdout')})[:300])

    report["pass"] = ok
    out = OUT.with_name("selftest-partial.json") if args.only else OUT
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=1))
    print("SELFTEST", "PASS" if ok else "FAIL", f"-> {out.relative_to(stack.ROOT)}")


if __name__ == "__main__":
    main()
