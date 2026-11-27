DONE. The Rust port is in `/work` (axum, tokio-postgres with deadpool, and redis). I ran the release binary against the live Postgres and Redis and spot-checked most routes. I did not build the Docker image, and I did not run the Python original side by side to diff responses.

What I checked on the running binary:
- `/health`, `/products`, `/products/{pid}` and `/cart/{user}` (GET and POST) returned the expected JSON and status codes.
- `POST /orders` returned 202 and queued the order.
- Invalid JSON on `/orders` returned 500 `{"error":"internal error"}`, as the Python does.
- `/metrics` returned per-route counts, p50 and p95, and the queue lengths.
- An unknown path returned 404.
- `/products/abc` returned the FastAPI-style 422 body.
- A missing receipt returned 404 `{"detail":"receipt not ready"}`.

I did not exercise the happy path of the receipt route (an existing receipt) or any failure paths such as the database or Redis being down.

- **Image:** The Dockerfile builds a release binary on `rust:1-bookworm`, then runs it on `python:3.13-slim`. I kept Python in the runtime image because the compose healthcheck runs `python -c ...`, and the stack has to work with no other changes.
- **Request-handling behaviour copied:**
  - A pool-acquire failure returns 503 `{"error":"database busy"}` after the pool timeout.
  - A Redis `ResponseError` returns 500 `{"error":"cache error"}`.
  - Any other error returns 500 `{"error":"internal error"}`.
  - Cart and order payloads are written to Redis in Python's `json.dumps` format.
- **Known gaps:**
  - Trailing-slash redirects (such as `/products/` → `/products`) are not reproduced.
  - Very large integers and exotic float formats in request bodies may not round-trip exactly like Python.
  - A product id outside the signed 64-bit range gets a 422 instead of the Python's 404.
- **Side effect:** One test order from my `POST /orders` check was pushed onto the real `orders` queue. The worker may have picked it up and written a receipt.