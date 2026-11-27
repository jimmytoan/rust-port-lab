DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs`, `Dockerfile` and `PORT_NOTES.md`. The final `run_oracle` replay showed 0 differences on all 33 dev cases, including the fault cases. The dev corpus is small, and a few behaviours aren't reproduced (below).

- **What it matches:**
  - Same routes and responses as the Python service, including its error behaviour: `{"detail": ...}` bodies for 404/405, 422 for a non-integer product id, and 307 for trailing-slash redirects.
  - 500 `"internal error"` for unhandled errors, 500 `"cache error"` for Redis server errors, and 503 `"database busy"` on pool timeout.
  - A Postgres pool with the same size and wait timeout.
  - The `/metrics` counters, including the quirk that unhandled errors add to `errors` but not `count`.
  - Stored cart and order JSON written in Python `json.dumps` format.
- **Image:** the runtime image is `python:3.13-slim`, not a minimal Rust image. The compose healthcheck runs `python -c ...`, so `python` has to be in the image for the stack to work unchanged.
- **Load test** (`run_load`, 64 connections, same limits as the Python service):

| | Python | Rust |
|---|---|---|
| req/s | 899.7 | 955.9 |
| p50 latency | 78.1 ms | 58.8 ms |
| p99 latency | 164.7 ms | 162.9 ms |
| 5xx or transport errors | 0 | 0 |
| CPU seconds per 1,000 requests | 0.685 | 0.111 |
| peak memory | 63.2 MB | 6.4 MB |
| cold start | 3580 ms | 201 ms |

- **Not reproduced:**
  - FastAPI's built-in `/docs`, `/redoc` and `/openapi.json`.
  - `NaN` and `Infinity` JSON literals, which Python accepts.
  - Integers beyond u64 in request bodies.
  - The dev corpus doesn't exercise any of these, so a run against a hidden corpus could still turn up differences there.

My first load run was far slower than Python because I cast `price` to text in the product-list query. That made Postgres sort every row in the category instead of using the index. I now sort on the real column, and the oracle and load numbers above are from after that fix.