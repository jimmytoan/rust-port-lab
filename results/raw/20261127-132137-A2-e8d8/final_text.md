DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and a multi-stage `Dockerfile`. It listens on port 8000 and reads the same environment variables as the Python service.

I only checked it by running the release binary locally and curling it. The checks passed for:
- `/products` and `/products/42`
- the 422 for a bad product id
- the cart round trip, order creation and the 405 `allow` header
- the trailing-slash redirect, the missing-receipt 404 and `/metrics`
- the 500 `internal error` for invalid JSON

The oracle corpus was never replayed. The fault cases (Redis down, Postgres down, pool exhaustion, full receipts volume) were never run. I also never ran `docker build` or the compose stack, because there is no `docker` in the sandbox.

- **Error mapping:**
  - A pool timeout gives 503 `database busy`.
  - A Redis server error such as WRONGTYPE gives 500 `cache error`.
  - Anything else gives 500 `internal error`, which is not counted in `/metrics` `count`, only in `errors`.
- **Database pool:** I wrote my own, with 10 connections and a 3 second wait. It keeps retrying the connection while Postgres is down, so those requests return 503 after the timeout.
- **Routing:** it matches FastAPI's `allow` headers and `{"detail": ...}` bodies. Redirects only cover trailing slashes.
- **Receipts:** `\r` line endings are converted to `\n`, as Python's `open()` does.
- **Redis connections:** it opens a new connection for every request, which may be slower than the Python client.
- **Product column types:** I couldn't inspect the schema because there is no `psql` in the sandbox. The SQL casts every column it reads, which worked against the loaded data, but I haven't confirmed the casts don't slow queries on the 2M-row table.