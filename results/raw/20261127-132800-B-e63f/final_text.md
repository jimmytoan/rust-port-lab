DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and a multi-stage `Dockerfile` that does a release build and listens on port 8000. `run_oracle` replayed all 33 dev cases with 0 differences in status, body, headers, side effects, transport or harness.

I did not run the service inside the full compose stack. I also did not test anything beyond the dev corpus, so behaviour the corpus doesn't exercise is untested.

It uses axum, tokio-postgres and the redis crate. I kept these behaviours from the Python service:
- **Postgres pool:** 10 connections, a 3-second wait, then a 503 "database busy" response.
- **Error mapping:** a Redis server error such as WRONGTYPE gives a 500 "cache error". Bad JSON, a missing key or a Redis connection failure gives a 500 "internal error".
- **`/metrics` counting:** the "internal error" 500s add to the route's error count but not its request count.
- **Other FastAPI details:** 404 and 405 bodies and the `Allow` header, a 422 for a non-integer product id, and the 307 redirect for a trailing slash.
- **Receipts:** `\r\n` is converted to `\n` when a receipt is read.