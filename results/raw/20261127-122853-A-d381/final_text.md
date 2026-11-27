DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and a multi-stage `Dockerfile`. I couldn't build the image because there's no `docker` command in the sandbox. I ran the release binary directly against the live Postgres and Redis instead.

**What I ran:** I tested `/health`, `/products`, `/products/{id}` (valid, non-numeric, and missing id), cart POST and GET, order POST (valid and invalid JSON), `/orders/{id}/receipt` (found and missing), an unknown route, and `/metrics`. Each returned the status and body the Python code would.

**What it covers:** The service uses axum, tokio-postgres with a deadpool pool, and a redis crate connection manager. It listens on 8000 and reads the same environment variables.
- **Behaviour matched on purpose:**
  - `{"detail": ...}` bodies for 404, 405 and 422.
  - The 503 "database busy" response on pool timeout, after waiting up to `DB_POOL_TIMEOUT`.
  - The "cache error" and "internal error" 500 responses.
  - Cart and order JSON is stored with Python's `json.dumps` formatting.
  - The `/metrics` latency and queue fields.
  - Logs use the same line format.
- **Things I did not test:**
  - Behaviour when Postgres or Redis goes down mid-run.
  - Large or odd numbers in request bodies, which may format differently from Python.
  - HEAD requests, which may differ from FastAPI's 405.
- **Startup:** if Redis is unreachable at startup, the service retries every second instead of crashing.
- **Healthcheck:** the compose healthcheck runs `python -c ...`, which the Rust image doesn't have. The "no other changes" requirement means that check will fail unless it's changed or Python is added to the image. I didn't change either.