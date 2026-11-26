"""Load-test the Python service and a port under identical container limits.

  uv run python -m loadtest.run --variant py1                 # Python as shipped: 1 uvicorn worker
  uv run python -m loadtest.run --variant pyN                 # Python at a fair setting: workers = API_CPUS
  uv run python -m loadtest.run --variant cand --image rp-cand-...  --label best-C

Measures throughput, p50/p99, CPU seconds per 1,000 requests (cgroup CPU time of the API container, from the Docker
stats API), peak memory, image size and cold start (container start until /health answers). Appends to results/load.jsonl.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import threading
import time
from datetime import datetime, timezone

from oracle import stack

CPUS = "2.0"
MEM = "512m"


def stats(container: str) -> dict:
    out = subprocess.run(["docker", "stats", "--no-stream", "--no-trunc", "--format", "{{json .}}", container],
                         capture_output=True, text=True).stdout
    return json.loads(out) if out.strip() else {}


def cpu_ns(container: str) -> int:
    """Cumulative CPU time of the container's cgroup, read from inside the Docker VM via a helper container."""
    cid = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", container], capture_output=True, text=True).stdout.strip()
    r = subprocess.run(["docker", "run", "--rm", "--privileged", "--cgroupns=host", "redis:7", "sh", "-c",
                        f"cat /sys/fs/cgroup/docker/{cid}/cpu.stat 2>/dev/null || "
                        f"cat /sys/fs/cgroup/system.slice/docker-{cid}.scope/cpu.stat"],
                       capture_output=True, text=True)
    for line in r.stdout.splitlines():
        if line.startswith("usage_usec"):
            return int(line.split()[1]) * 1000
    raise RuntimeError(f"cannot read cpu.stat for {container}: {r.stderr[:300]}")


def mem_bytes(container: str) -> int:
    s = stats(container).get("MemUsage", "0B / 0B").split("/")[0].strip()
    units = {"KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "B": 1}
    for u, m in units.items():
        if s.endswith(u):
            return int(float(s[: -len(u)]) * m)
    return 0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", choices=["py1", "pyN", "cand"], required=True)
    ap.add_argument("--image")
    ap.add_argument("--label", default="")
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--conc", type=int, default=16, help="connections per load process")
    ap.add_argument("--procs", type=int, default=4)
    args = ap.parse_args()

    stack.sh(["docker", "build", "-q", "-t", "rustport-loadgen", str(stack.ROOT / "loadtest")])
    env = {"API_CPUS": CPUS, "API_MEM": MEM, "PY_WORKERS": "1"}
    if args.variant == "pyN":
        env["PY_WORKERS"] = str(int(float(CPUS)))
    target = "py" if args.variant.startswith("py") else "cand"
    image = args.image if target == "cand" else "rustport-api-py"
    import os
    os.environ.update(env)
    stack.reset_state()
    cold = stack.start_target(target, image if target == "cand" else None)
    container = "rustport-api-py-1" if target == "py" else "rustport-api-cand-1"
    if target == "cand":
        stack.compose("stop", "api-py")  # keep the idle oracle service from sharing the box during the measurement
    peak = [0]
    stop = threading.Event()

    def sampler():
        while not stop.is_set():
            peak[0] = max(peak[0], mem_bytes(container))
            time.sleep(1)

    c0 = cpu_ns(container)
    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    host = "api-py" if target == "py" else "api-cand"
    warm = 5
    r = subprocess.run(["docker", "run", "--rm", "--network", "rustport_default", "--cpus", "4",
                        "-e", f"TARGET=http://{host}:8000", "-e", f"CONC={args.conc}", "-e", f"PROCS={args.procs}",
                        "-e", f"DURATION={args.duration}", "-e", f"WARMUP={warm}", "rustport-loadgen"],
                       capture_output=True, text=True, timeout=args.duration + 120)
    c1 = cpu_ns(container)
    stop.set()
    th.join(3)
    load = json.loads(r.stdout.strip().splitlines()[-1])
    cpu_s = (c1 - c0) / 1e9
    total_req = load["requests"] * (args.duration + warm) / args.duration  # CPU window includes warm-up
    size = int(stack.sh(["docker", "image", "inspect", image, "--format", "{{.Size}}"]).stdout.strip())
    rec = {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "variant": args.variant, "label": args.label,
           "image": image, "api_cpus": CPUS, "api_mem": MEM, "py_workers": env["PY_WORKERS"] if target == "py" else None,
           **load, "cpu_s": round(cpu_s, 2), "cpu_s_per_1k_req": round(cpu_s / total_req * 1000, 3),
           "peak_mem_mb": round(peak[0] / 2 ** 20, 1), "image_mb": round(size / 1e6, 1), "cold_start_ms": cold}
    print(json.dumps(rec))
    with (stack.ROOT / "results" / "load.jsonl").open("a") as fh:
        fh.write(json.dumps(rec) + "\n")
    stack.stop_target("cand", image if target == "cand" else None)
    os.environ["PY_WORKERS"] = "1"
    stack.FAULTED["on"] = True
    stack.reset_state()
    stack.start_target("py", None)


if __name__ == "__main__":
    main()
