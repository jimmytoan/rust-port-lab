"""Closed-loop HTTP load with the shop traffic mix (app/traffic/traffic.py, minus the think time).

Runs PROCS processes x CONC connections each for DURATION seconds against TARGET; prints one JSON line:
requests, errors (status >= 500 or transport), throughput, p50/p99 ms. The mix is read-heavy and hits Postgres
and Redis, so this measures a realistic service, not a hello-world loop.
"""
import asyncio, json, multiprocessing as mp, os, random, time

import httpx

TARGET = os.getenv("TARGET", "http://api:8000")
CONC = int(os.getenv("CONC", "32"))
PROCS = int(os.getenv("PROCS", "4"))
DURATION = float(os.getenv("DURATION", "30"))
WARMUP = float(os.getenv("WARMUP", "5"))


async def worker(client, n, end, warm, lat, err):
    rng = random.Random(n)
    user = f"load{n}"
    while (now := time.perf_counter()) < end:
        r = rng.random()
        try:
            if r < 0.45:
                resp = await client.get(f"/products?category=cat-{rng.randint(0, 49)}")
            elif r < 0.65:
                resp = await client.get(f"/products/{rng.randint(1, 2_000_000)}")
            elif r < 0.80:
                resp = await client.post(f"/cart/{user}", json={"product_id": rng.randint(1, 2_000_000), "qty": 1, "note": "x" * 2000})
            elif r < 0.90:
                resp = await client.get(f"/cart/{user}")
            else:
                items = [{"product_id": rng.randint(1, 2_000_000), "qty": 1, "price": 9.99} for _ in range(rng.randint(1, 4))]
                resp = await client.post("/orders", json={"user_id": user, "items": items})
            bad = resp.status_code >= 500
        except httpx.HTTPError:
            bad = True
        t = time.perf_counter()
        if now >= warm:
            lat.append((t - now) * 1000)
            err[0] += bad


async def proc_main(pid, q):
    lat, err = [], [0]
    start = time.perf_counter()
    warm, end = start + WARMUP, start + WARMUP + DURATION
    limits = httpx.Limits(max_connections=CONC, max_keepalive_connections=CONC)
    async with httpx.AsyncClient(base_url=TARGET, timeout=30, limits=limits) as c:
        await asyncio.gather(*(worker(c, pid * 1000 + i, end, warm, lat, err) for i in range(CONC)))
    q.put((lat, err[0]))


def run(pid, q):
    try:
        import uvloop; uvloop.install()
    except ImportError:
        pass
    asyncio.run(proc_main(pid, q))


if __name__ == "__main__":
    q = mp.Queue()
    ps = [mp.Process(target=run, args=(i, q)) for i in range(PROCS)]
    [p.start() for p in ps]
    lat, errs = [], 0
    for _ in ps:
        l, e = q.get(); lat += l; errs += e
    [p.join() for p in ps]
    lat.sort()
    pct = lambda p: round(lat[min(len(lat) - 1, int(len(lat) * p))], 1) if lat else None
    print(json.dumps({"requests": len(lat), "errors": errs, "rps": round(len(lat) / DURATION, 1),
                      "p50_ms": pct(0.50), "p99_ms": pct(0.99), "conc": CONC * PROCS, "duration_s": DURATION}))
