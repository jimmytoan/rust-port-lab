DONE: the Rust port is in `/work`. It builds in release mode and passes a manual smoke test against the live Postgres and Redis. I didn't build the Docker image, because there's no `docker` in the sandbox, so the multi-stage `Dockerfile` is untested. I also didn't run the compose stack or compare responses against the Python service side by side.

- **What's there:** `Cargo.toml`, `src/main.rs`, and a multi-stage `Dockerfile`. The service listens on port 8000 and reads the same environment variables, including `DB_POOL_MAX`, `DB_POOL_TIMEOUT`, `RECEIPTS_DIR` and `LOG_LEVEL`.
- **Routes covered:** `/health`, `/metrics`, `/products`, `/products/{id}`, `GET` and `POST` on `/cart/{user}`, `POST /orders`, and `/orders/{id}/receipt`. Each of these returned the expected response in the smoke test except the receipt route, where I only checked the "not ready" 404.
- **Failure behaviour copied from the Python service:**
  - A pool timeout returns 503 `{"error":"database busy"}`.
  - A Redis error reply returns 500 `{"error":"cache error"}`.
  - Any other error returns 500 `{"error":"internal error"}`, counted in the route's errors but not its count.
  - A bad product id returns FastAPI's 422 body.
  - A trailing slash gets a 307 redirect, and a wrong method gets a 405.
- **Cart and order data:** these are written to Redis in Python's `json.dumps` format (`", "` and `": "` separators, ASCII-escaped), in case the worker reads them.
- **Healthcheck:** the compose healthcheck runs `python -c ...`, and the Rust image has no Python. I made `/usr/local/bin/python` a symlink to the service binary. When started under that name, the binary just requests `/health` on localhost:8000 and exits 0 on success. This keeps the compose file unchanged.
- **Known gaps:**
  - Exotic JSON input, such as integers beyond 64 bits or very large and small floats, may print differently from Python.
  - Python's 40-thread cap on the sync handlers isn't reproduced.
- **Test data:** my test order and cart entry are removed from Redis.