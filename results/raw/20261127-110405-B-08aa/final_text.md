DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and `Dockerfile`. On the final oracle run all 33 dev cases matched the Python service, with no differences in status, body, headers or side effects. The oracle only covers the dev corpus, so behaviour outside it is untested.

It is built on axum, tokio-postgres and the redis crate, and uses the same env vars and port 8000. I wrote the routing by hand so 404, 405 (with `Allow`), 422 on a bad product id, and trailing-slash 307 redirects follow FastAPI's rules. I also reproduced several other FastAPI behaviours:
- **Error responses:** pool timeout gives 503 `database busy`, a Redis server error gives 500 `cache error`, and any other failure gives 500 `internal error`.
- **`/metrics`:** it counts requests the way the Python middleware does, including skipping the count for unhandled 500s.
- **DB pool:** it is capped at `DB_POOL_MAX` connections with a `DB_POOL_TIMEOUT` wait. It keeps one connection open from startup. That matters because the first product request after Postgres stops returns 500 in Python, then 503 after that.

The compose healthcheck for `api` runs `python -c ...`, so the runtime image also installs `python3` and `python-is-python3`. Without them the healthcheck would fail and `proxy` would never start.

The runtime image is `debian:stable-slim`. I did not run the full compose stack, only the oracle.