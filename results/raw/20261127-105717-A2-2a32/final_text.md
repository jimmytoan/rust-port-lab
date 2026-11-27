DONE. The Rust port is in `/work`, but I couldn't build the Docker image because the sandbox has no `docker`. I also couldn't replay `oracle/dev.jsonl`, so nothing is compared against the Python service.

I did build it with `cargo build --release` and ran it against the live Postgres and Redis. These calls returned what I expect from the Python code:
- **Products and health:** `/health`, `/products`, `/products/{id}` (including 404 and the 422 body for a non-integer id) and the 307 redirect for `/products/`.
- **Carts:** cart add and get, and Redis wrong-type returning `{"error":"cache error"}`.
- **Orders:** `/orders` returned 202 for a valid body and 500 `{"error":"internal error"}` for invalid JSON.
- **Other:** 404 and 405 (with the `Allow` header) for unknown routes and wrong methods, and `/metrics`.

I did not test the Redis-down, Postgres-down, pool-exhaustion or full-volume cases, or the receipt route. Those paths exist in the code but have never run.

**What's in place:**
- **Routing:** it uses axum with one fallback handler that routes by hand, to reproduce FastAPI's 404, 405, 422 and 307 responses and bodies.
- **Postgres pool:** it is custom, with `DB_POOL_MAX` slots, a `DB_POOL_TIMEOUT` wait and a 2-second connect timeout. A timeout or an unreachable database gives 503 `{"error":"database busy"}`.
- **Failure handling:** Redis response errors give 500 `{"error":"cache error"}`. Every other failure gives 500 `{"error":"internal error"}`, which is counted in `/metrics` errors but not in the request counts, as in Python.
- **Dockerfile:** `/work/Dockerfile` is a multi-stage release build that listens on port 8000.
- **Healthcheck:** the unchanged compose healthcheck runs `python -c ...`, which the Rust image wouldn't have. I added a small shell script installed as `python` that does a GET on `/health`. I ran the script against the local binary, and it exited 0.

**Known gaps:**
- **Receipts:** the route converts `\r\n` to `\n` to match Python's text-mode read.
- **Numbers:** Python's integer and float formatting is only approximated for unusual numbers.
- **Cart ids:** the cart hash key is the `product_id` formatted the way Python's `str()` would.