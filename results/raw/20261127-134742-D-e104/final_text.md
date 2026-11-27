DONE — the Rust port is in `/work`. The final oracle run showed 0 differences across all 33 dev cases, including the Redis-down, Postgres-down, pool-exhaustion and full-receipts-volume cases.

**Load test** (same limits as Python, 64 connections):

| | Python | Rust |
|---|---|---|
| Requests/s | 900 | 938 |
| p50 / p99 latency | 78 / 165 ms | 74 / 166 ms |
| 5xx or transport errors | 0 | 0 |
| CPU seconds per 1,000 requests | 0.685 | 0.128 |
| Peak memory | 63 MB | 6 MB |

Throughput looks capped by the 10-connection database pool, since each `/products/{pid}` request holds a connection for 50 ms. The Rust service can't go much faster than Python on this mix.

- **Healthcheck workaround:** `compose.yaml` runs `python -c ...` as the healthcheck, and I couldn't change it. The image therefore has a `python` symlink to the binary, which does a GET on `/health` and exits 0 or 1 when called under that name. It ignores the `-c` arguments.
- **Quirks kept on purpose:**
  - Bad JSON, a missing key, or a Redis connection failure returns 500 `internal error`, and `/metrics` counts it as an error but not as a request.
  - A Redis server error (wrong key type, out of memory) returns 500 `cache error`.
  - A pool wait of 3 s returns 503 `database busy`.
  - The pool opens one connection at startup and doesn't health-check idle ones, so the first request after a database restart gets a 500, as in Python.
  - 404, 405, 422 and slash-redirect responses follow FastAPI's formats.
- **Approximations:** these are not covered by the corpus. Python-only JSON extensions (`NaN`, very large integers) are only approximated. The log format differs from Python's.
- **Bug found during load testing:** an early version aliased `price::float8` as `price`, so `ORDER BY price` sorted on the cast and skipped the index. Throughput collapsed to 32 requests/s until I renamed the aliases.

`PORT_NOTES.md` lists these behaviours.