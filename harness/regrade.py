"""Re-grade finished runs without model calls (e.g. after a normalisation rule changes).

  uv run python -m harness.regrade --run-ids 20261127-021647-A-86ae
Rebuilds the image from the saved workspace, replays holdout + dev, rewrites grade.json and the run's runs.jsonl line
(adding "regraded": <timestamp>, and keeping the previous holdout summary under "grade_before").
"""
import argparse
import json
from datetime import datetime, timezone

from . import run


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-ids", required=True)
    args = ap.parse_args()
    runs_file = run.RESULTS / "runs.jsonl"
    lines = [json.loads(l) for l in runs_file.read_text().splitlines()]
    for rid in args.run_ids.split(","):
        rec = next(r for r in lines if r["run_id"] == rid)
        ws = run.RESULTS / "raw" / rid / "workspace"
        graded = run.grade(ws, f"rp-cand-{rid.lower()}", log=print)
        (ws.parent / "grade.json").write_text(json.dumps(graded, indent=1, default=str))
        before = rec["grade"].get("holdout", {})
        rec["grade_before"] = {"holdout": {k: before.get(k) for k in ("cases_differing", "diffs", "by_class")}}
        rec["grade"] = {k: ({kk: vv for kk, vv in v.items() if kk != "diffs"} if isinstance(v, dict) else v)
                        for k, v in graded.items()}
        rec["regraded"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        (ws.parent / "record.json").write_text(json.dumps(rec, indent=1, default=str))
        h = graded.get("holdout", {})
        print(rid, "holdout", h.get("cases_differing"), h.get("by_class"), "dev", graded.get("dev", {}).get("cases_differing"))
    runs_file.write_text("".join(json.dumps(r, default=str) + "\n" for r in lines))


if __name__ == "__main__":
    main()
