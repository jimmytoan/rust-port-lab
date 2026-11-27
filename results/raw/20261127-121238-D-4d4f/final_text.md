DONE. The Rust port is in `/work`. It builds from `/work/Dockerfile` as a release build and listens on port 8000. The oracle shows 0 differences across all 33 dev-corpus cases, including the Redis-down, Postgres-down, pool-exhaustion and full-volume cases.

**Load test (64 connections, same limits as the Python service):**

| | Python (1 worker) | Rust |
|---|---|---|
| req/s | 899.7 | 948.9 |
| p50 ms | 78.1 | 59.9 |
| p99 ms | 164.7 | 161.5 |
| 5xx or transport errors | 0 | 0 |
| CPU s per 1k requests | 0.685 | 0.12 |
| peak memory MB | 63.2 | 6.1 |
| cold start ms | 3580 | 153 |

Throughput is limited by the Postgres container, not the service, so the gain shows in CPU, memory and startup rather than req/s.

**Things I did that you might not expect:**
- **Healthcheck shim:** the compose healthcheck runs `python -c "…urlopen('http://localhost:8000/health')"`, and I couldn't change the compose file. The image symlinks `python` to the Rust binary, which does a plain GET to the URL it finds in the arguments. Exit 0 means a 2xx response. It does not run Python code, so a healthcheck that does anything other than fetch that URL would not behave the same.
- **Python quirks kept:** unhandled errors return 500 and are counted in `errors` only, as in the Python service. JSON stored in Redis uses Python's `json.dumps` formatting. The first request after Postgres goes down returns 500, then 503 once the pool can't reconnect.
- **Query alias:** I cast `price` to float and gave it an alias. Without the alias, `ORDER BY price` ignored the `(category, price)` index and the first load run collapsed to 33 req/s with 137 5xx errors.

**Not replicated:** FastAPI's 40-thread limit on sync handlers, log output, and `NaN`/`Infinity` tokens in request JSON. The corpus doesn't exercise any of these, so the oracle can't confirm they match. They are listed in `/work/PORT_NOTES.md` along with the other behaviours I reproduced.