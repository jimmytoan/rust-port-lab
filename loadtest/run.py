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


HEALTHCHECK = ["python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8000/health')"]


def measure(variant: str, image: str | None = None, duration: int = 60, label: str = "", conc: int = 16, procs: int = 4,
            healthcheck: bool = False, record: bool = True, restore: bool = True) -> dict:
    """One load measurement. variant py1 | pyN | cand. Returns the record (also appended to results/load.jsonl if record)."""
    import os
    for attempt in range(3):  # a transient Docker build failure once stopped a long batch
        if stack.sh(["docker", "build", "-q", "-t", "rustport-loadgen", str(stack.ROOT / "loadtest")], check=False).returncode == 0:
            break
        time.sleep(10)
    env = {"API_CPUS": CPUS, "API_MEM": MEM, "PY_WORKERS": "1"}
    if variant == "pyN":
        env["PY_WORKERS"] = str(int(float(CPUS)))
    target = "py" if variant.startswith("py") else "cand"
    image = image if target == "cand" else "rustport-api-py"
    os.environ.update(env)
    stack.reset_state()
    cold = stack.start_target(target, image if target == "cand" else None)
    container = "rustport-api-py-1" if target == "py" else "rustport-api-cand-1"
    hc = None
    if healthcheck:  # the original compose healthcheck, run inside the container exactly as compose would
        r = subprocess.run(["docker", "exec", container, *HEALTHCHECK], capture_output=True, text=True, timeout=30)
        hc = {"ok": r.returncode == 0, "exit": r.returncode, "out": (r.stdout + r.stderr)[-300:]}
    if target == "cand":
        stack.compose("stop", "api-py")  # keep the idle oracle service from sharing the box during the measurement
        stack.FAULTED["on"] = True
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
                        "-e", f"TARGET=http://{host}:8000", "-e", f"CONC={conc}", "-e", f"PROCS={procs}",
                        "-e", f"DURATION={duration}", "-e", f"WARMUP={warm}", "rustport-loadgen"],
                       capture_output=True, text=True, timeout=duration + 120)
    c1 = cpu_ns(container)
    stop.set()
    th.join(3)
    load = json.loads(r.stdout.strip().splitlines()[-1])
    cpu_s = (c1 - c0) / 1e9
    total_req = max(load["requests"] * (duration + warm) / duration, 1)  # CPU window includes warm-up
    size = int(stack.sh(["docker", "image", "inspect", image, "--format", "{{.Size}}"]).stdout.strip())
    rec = {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "variant": variant, "label": label,
           "image": image, "api_cpus": CPUS, "api_mem": MEM, "py_workers": env["PY_WORKERS"] if target == "py" else None,
           **load, "cpu_s": round(cpu_s, 2), "cpu_s_per_1k_req": round(cpu_s / total_req * 1000, 3),
           "peak_mem_mb": round(peak[0] / 2 ** 20, 1), "image_mb": round(size / 1e6, 1), "cold_start_ms": cold}
    if hc is not None:
        rec["healthcheck"] = hc
    if record:
        with (stack.ROOT / "results" / "load.jsonl").open("a") as fh:
            fh.write(json.dumps(rec) + "\n")
    if target == "cand":
        stack.stop_target("cand", image)
    os.environ["PY_WORKERS"] = "1"
    stack.FAULTED["on"] = True
    if restore:
        stack.reset_state()
        stack.start_target("py", None)
    return rec


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", choices=["py1", "pyN", "cand"], required=True)
    ap.add_argument("--image")
    ap.add_argument("--label", default="")
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--conc", type=int, default=16, help="connections per load process")
    ap.add_argument("--procs", type=int, default=4)
    args = ap.parse_args()
    rec = measure(args.variant, args.image, args.duration, args.label, args.conc, args.procs, healthcheck=args.variant == "cand")
    print(json.dumps(rec))


if __name__ == "__main__":
    main()
