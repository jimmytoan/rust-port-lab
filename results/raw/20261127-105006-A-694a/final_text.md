DONE: I've ported the service to Rust, but I couldn't build the Docker image here, so `/work/Dockerfile` hasn't been run. I tested the release binary directly against the live Postgres and Redis.

**What I ran:** I started the binary from my shell and hit these routes:
- `/health`
- `/products` (with and without `category`)
- `/products/{pid}` (valid id, non-integer id, and an id that doesn't exist)
- `/cart/{user}` (POST then GET)
- `/orders` (valid body, and an empty body)
- `/orders/{oid}/receipt` for a receipt that doesn't exist
- `/metrics`
- an unknown path

All responses had the shapes and status codes I expected from reading `main.py`. I didn't compare them side by side against the running Python service.

**What's in `/work`:**
- **Rust service:** `Cargo.toml` and `src/main.rs`, built on axum, tokio-postgres with a deadpool pool, and the redis crate.
- **Dockerfile:** a multi-stage build with `cargo build --release`. The final stage is `python:3.13-slim`, kept only because the compose healthcheck runs `python -c ...`. A leaner base image would make that healthcheck fail.
- **Configuration:** the service reads the same environment variables and listens on port 8000.

**What it copies from the Python version:**
- **Errors:** 503 `{"error":"database busy"}` when the DB pool times out, 500 `{"error":"cache error"}` for Redis command errors, and 500 `{"error":"internal error"}` for everything else.
- **FastAPI-style bodies:** the same 422 body for a non-integer `pid`, and `{"detail":"Not Found"}` for 404.
- **Stored JSON:** Python's `json.dumps` formatting (`", "` and `": "` separators, non-ASCII escaped) for cart items and queued orders.
- **Metrics:** per-route counts, errors and p50/p95 over the last 500 samples, plus queue lengths, with the same quirk that unhandled 500s count as errors but not as requests.
- **Receipts:** line endings converted to `\n`, as Python's text-mode read does.

**Known gaps (rare edge cases):**
- Python's trailing-slash redirects aren't reproduced.
- Very large integers in request bodies are handled differently.
- The text of the error string in `/metrics` when Redis is down won't match Python's.

**Test data:** my tests left a cart (`cart:bob`) and one queued order in Redis. I deleted both.