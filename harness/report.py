"""Summarise results/runs.jsonl for one tag.  uv run python -m harness.report --tag pilot

Runs whose agent stopped with a provider/harness error are excluded and counted, never silently mixed in.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from statistics import mean

from oracle.stack import ROOT


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="pilot")
    args = ap.parse_args()
    hold = {json.loads(l)["id"]: json.loads(l) for l in (ROOT / "holdout/holdout.jsonl").read_text().splitlines()}
    runs = [json.loads(l) for l in (ROOT / "results/runs.jsonl").read_text().splitlines()]
    runs = [r for r in runs if r["tag"] == args.tag]
    errored = [r for r in runs if r["agent"]["stopped_by"] == "error"]
    good = [r for r in runs if r["agent"]["stopped_by"] != "error"]
    print(f"tag={args.tag}: {len(runs)} runs, {len(errored)} excluded as provider/harness errors")
    by_arm = defaultdict(list)
    for r in good:
        by_arm[(r["arm"], r["model"])].append(r)
    nh = len(hold)
    cols = ["arm", "model", "n", "builds", f"holdout cases differ (of {nh})", "of which novel", "of which v2",
            "holdout diffs by class", "dev cases differ (of 33)", "healthcheck", "load gate", "load req/s (py)", "load 5xx",
            "CPU s/1k req (py)", "load calls", "first oracle: cases differ", "oracle calls", "cost $", "turns", "wall min",
            "rust loc", "unwrap+expect", "unsafe", "own tests", "stopped by"]
    print("| " + " | ".join(cols) + " |\n|" + "---|" * len(cols))
    for (arm, model), rs in sorted(by_arm.items()):
        def per(fn):
            return ", ".join(str(fn(r)) for r in rs)
        def hc(r, novel=None):
            h = r["grade"].get("holdout") or {}
            if "cases" not in h or not isinstance(h["cases"], list):
                return "-"
            key = "v2" if novel == "v2" else "novel"
            cs = h["cases"] if novel is None else [c for c in h["cases"] if hold.get(c, {}).get(key)]
            return len(cs)
        def cls(r):
            h = r["grade"].get("holdout") or {}
            b = h.get("by_class") or {}
            return "/".join(str(b.get(k, 0)) for k in ("status", "body", "headers", "side_effects", "transport")) if b else "-"
        row = [arm, model, len(rs), per(lambda r: "y" if r["grade"]["builds"] else "n"), per(hc),
               per(lambda r: hc(r, True)), per(lambda r: hc(r, "v2")), per(cls),
               per(lambda r: (r["grade"].get("dev") or {}).get("cases_differing", "-")),
               per(lambda r: {True: "y", False: "n"}.get((r["grade"].get("healthcheck") or {}).get("ok"), "-")),
               per(lambda r: {True: "pass", False: "FAIL"}.get((r["grade"].get("load_gate") or {}).get("pass"), "-")),
               per(lambda r: f'{(r["grade"].get("load") or {}).get("rps", "-")} ({(r["grade"].get("load_py") or {}).get("rps", "-")})'),
               per(lambda r: (r["grade"].get("load") or {}).get("errors", "-")),
               per(lambda r: f'{(r["grade"].get("load") or {}).get("cpu_s_per_1k_req", "-")} ({(r["grade"].get("load_py") or {}).get("cpu_s_per_1k_req", "-")})'),
               per(lambda r: r["tool_calls"].get("load", 0)),
               per(lambda r: (r.get("first_oracle") or {}).get("cases_differing", "-")),
               per(lambda r: r["tool_calls"].get("oracle", 0)),
               f"{sum(r['agent']['cost_usd'] or 0 for r in rs):.2f} (mean {mean(r['agent']['cost_usd'] or 0 for r in rs):.2f})",
               per(lambda r: r["agent"]["turns"]), per(lambda r: round(r["elapsed_s"] / 60)),
               per(lambda r: r["grade"]["code"]["rust_loc"]),
               per(lambda r: r["grade"]["code"]["unwrap"] + r["grade"]["code"]["expect"]),
               per(lambda r: r["grade"]["code"]["unsafe"]), per(lambda r: r["grade"]["code"]["tests"]),
               per(lambda r: r["agent"]["stopped_by"])]
        print("| " + " | ".join(str(x) for x in row) + " |")
    print("\nholdout diffs by class = status/body/headers/side_effects/transport (counts of individual diffs)")
    print(f"total spend this tag: ${sum(r['agent']['cost_usd'] or 0 for r in runs):.2f}")


if __name__ == "__main__":
    main()
