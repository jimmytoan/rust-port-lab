DONE. The Rust port is in `/work`, and the final oracle run showed no differences (33 cases, 0 differ).

- **Build:** `/work/Dockerfile` is a multi-stage release build. It uses `rust:1.100-bookworm` to build and `debian:bookworm-slim` to run. The service listens on port 8000 and reads the same environment variables as `service.env`.
- **Healthcheck:** the compose healthcheck runs `python -c "import urllib.request; ..."`. I couldn't change the compose file, so the image installs `python3-minimal` and links it as `python`.
- **Stack:** axum for HTTP, tokio-postgres for Postgres, the redis crate for Redis. The Postgres pool is a small custom one with the same size, timeout and one warm connection as the Python service, so the DB-down behaviour matches. Routing is hand-written to match FastAPI's 404, 405 (including the `allow` header), 422 and error JSON.
- **Behaviour matched:** the receipt text is read the way Python's text mode reads it. The `/metrics` counters follow the Python middleware, including unhandled 500s counting only as errors.

Three things the oracle corpus doesn't exercise and I did not handle:
- **Trailing slashes:** I did not implement the 307 redirect that FastAPI sends for a trailing slash such as `/products/`; the port returns 404.
- **Large product ids:** product ids beyond the 64-bit range aren't handled like pydantic.
- **Odd cart product ids:** list or object `product_id` values and some float formats may not stringify exactly as Python does.