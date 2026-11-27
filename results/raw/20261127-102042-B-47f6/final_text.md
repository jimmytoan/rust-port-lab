DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and `Dockerfile`. The oracle run shows 0 differences across all 33 cases. That covers status, body, headers, side effects and transport, and includes the Redis-down, Postgres-down, pool-exhaustion and full-receipts-volume cases.

- **Healthcheck and the runtime image:** The compose healthcheck runs `python -c ...`, and I can't change the compose file. So the runtime image is `python:3.13-slim` with the Rust binary copied in. The service itself is pure Rust.
- **Hand-written behaviour:** I replicated these by hand to match Python:
  - FastAPI's JSON bodies for 404, 405 and 422.
  - `Allow` headers.
  - The `/metrics` bookkeeping, including that unhandled exceptions raise `errors` but not `count`.
  - Python-style `json.dumps` for the values stored in Redis.
  - The pool-timeout 503s and the 500s when Postgres or Redis is down.
- **Not covered by the corpus:** I didn't implement Starlette's trailing-slash redirects (for example `/health/` returns 404 here). I also didn't handle exotic Python number or JSON parsing, such as `NaN` or very large integers. The oracle corpus doesn't exercise either.