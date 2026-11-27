"""Final load comparison (PLAN.md): Python at 1 worker and at workers = cores, and the best port of each arm.

  uv run python -m loadtest.final [--duration 60] [--repeats 3]

"Best" = fewest holdout cases differing in the full run (ties: first trial). A port that failed the load gate is measured
after one hand fix, the same in every case: `ORDER BY price` -> `ORDER BY products.price` (so the sort uses the table column
and its index, not the output column's cast). The fix is applied to a copy of the workspace; the agent's files are untouched.
Every measurement is appended to results/load.jsonl with label final-*.
"""

from __future__ import annotations

import argparse
import json
import shutil

from loadtest.run import measure
from oracle import stack

RAW = stack.ROOT / "results" / "raw"
FIX_OLD, FIX_NEW = "ORDER BY price LIMIT 20", "ORDER BY products.price LIMIT 20"


def best_per_arm() -> dict[str, dict]:
    runs = [json.loads(l) for l in (stack.ROOT / "results" / "runs.jsonl").read_text().splitlines()]
    best: dict[str, dict] = {}
    for r in runs:
        if r["tag"] != "full" or not r["grade"].get("builds"):
            continue
        n = r["grade"]["holdout"]["cases_differing"]
        if r["arm"] not in best or n < best[r["arm"]]["grade"]["holdout"]["cases_differing"]:
            best[r["arm"]] = r
    return best


def image_for(r: dict) -> tuple[str, bool]:
    tag = f"rp-cand-{r['run_id'].lower()}"
    if r["grade"]["load_gate"]["pass"]:
        return tag, False
    src = RAW / r["run_id"] / "workspace"
    dst = stack.RUNTIME_DIR / "fixed" / r["run_id"]
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))
    hits = [p for p in dst.rglob("*.rs") if FIX_OLD in p.read_text()]
    assert len(hits) == 1, f"{r['run_id']}: expected one file with the slow ORDER BY, found {len(hits)}"
    hits[0].write_text(hits[0].read_text().replace(FIX_OLD, FIX_NEW))
    fixed = tag + "-fixed"
    stack.sh(["docker", "build", "-q", "-t", fixed, str(dst)], timeout=1800)
    return fixed, True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--repeats", type=int, default=3)
    args = ap.parse_args()
    plan = [("py1", None, "final-py1"), ("pyN", None, "final-pyN")]
    for arm, r in sorted(best_per_arm().items()):
        img, fixed = image_for(r)
        plan.append(("cand", img, f"final-{arm}-{r['run_id'][-4:]}{'-handfixed' if fixed else ''}"))
    print(json.dumps(plan))
    loadfile = stack.ROOT / "results" / "load.jsonl"
    have: dict[str, int] = {}
    for line in loadfile.read_text().splitlines():  # resumable: count measurements already recorded per label
        lab = json.loads(line).get("label", "")
        have[lab] = have.get(lab, 0) + 1
    for rep in range(args.repeats):
        for variant, img, label in plan:
            if have.get(label, 0) > rep:
                continue
            rec = measure(variant, img, args.duration, label, healthcheck=variant == "cand")
            print(json.dumps({"rep": rep, "label": label, **{k: rec.get(k) for k in
                  ("rps", "p50_ms", "p99_ms", "errors", "cpu_s_per_1k_req", "peak_mem_mb", "cold_start_ms", "image_mb")}}),
                  flush=True)


if __name__ == "__main__":
    main()
