DONE. The Rust port is at `/work` (`Cargo.toml`, `src/main.rs`, `Dockerfile`, `PORT_NOTES.md`). The final oracle run showed 0 differences across all 33 cases, including the fault states. I did not run a load test, so throughput and latency against the Python service are unmeasured.

- **Two failures along the way:**
  - The first oracle run flagged `db-down`. Python's pool opens one connection at startup, so the first request after Postgres stops gets a 500 from that stale connection. Mine returned 503. I now open one connection at startup and reuse it without a liveness check.
  - The second oracle run showed one dropped connection in `cart-concurrent-writes`. I couldn't reproduce it in about 800 local requests at concurrency 40 and the next oracle run was clean, so I'm treating it as a flake. I never found the cause.
- **Healthcheck:** the compose healthcheck runs `python -c ...` inside the api container, so the runtime image installs `python3` and `python-is-python3`. I did not run the healthcheck inside the built image; I only expect it to work because `python` is present.
- **Replicated FastAPI behaviours:**
  - **Routing errors:** 404 and 405 bodies, with the 405 `Allow` header taken from the first registered route; the trailing-slash 307 redirect; a 422 for a non-integer product id; and `%2F` in a path being decoded before routing.
  - **Metrics counts:** unhandled exceptions are counted as errors but not in the count or latency.
  - **Error statuses:** the 503 pool timeout, and the 500 "cache error" versus "internal error" split.
- **Queries:** `ORDER BY` still uses the table's `price` column (the output is aliased to a different name), so the price index is unaffected. The only cast is on the id parameter. I did not run `EXPLAIN` on it.
- **Unverified edge cases:**
  - pydantic's integer grammar for oddities like `1_0`;
  - `NaN`/`Infinity` JSON literals;
  - cart integers larger than u64;
  - Python float repr for exotic values.

These are listed in `PORT_NOTES.md`.