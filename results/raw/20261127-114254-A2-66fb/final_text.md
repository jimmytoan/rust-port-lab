DONE. The Rust port is in `/work` (`Cargo.toml`, `src/main.rs`, `Dockerfile`). I ran the release binary against the live Postgres and Redis, but I haven't built the Docker image or replayed the oracle corpus. There's no docker or replay tool in the sandbox.

**Checked by hand:**
- **Products:** `/products/42` returns 200. `/products/-5` returns 404 `{"detail":"Not Found"}`. `/products/abc` returns FastAPI's 422 `int_parsing` body.
- **Redirect and 405:** `/products/` redirects with 307. `DELETE /cart/zz` returns 405 with `allow: POST`, the same single-method header Starlette sends.
- **Cart and orders:** a cart POST followed by a GET round-trips. A valid order returns 202 with a uuid. Malformed JSON on `/orders` returns 500 `{"error":"internal error"}`.
- **Metrics:** `/metrics` returned the expected route counts and the queue lengths.

**Behaviours I copied from the Python source:**
- **Unhandled errors:** an unhandled exception adds to the route's `errors` count but not to `count` or the latency samples.
- **Redis errors:** a Redis server error such as WRONGTYPE or OOM returns 500 `{"error":"cache error"}`. A Redis connection failure returns 500 `{"error":"internal error"}`.
- **Postgres pool:** at most 10 connections, a 3-second wait, then 503 `{"error":"database busy"}`. When Postgres is down it retries connecting until that 3 seconds runs out, then returns 503. A connection that went stale during an outage fails its first query with a 500, as psycopg's pool did.
- **Receipts:** a missing file gives 404 `receipt not ready`, and `\r\n` is converted to `\n` as Python's text mode does.

**Not exercised:** the fault cases (Redis down, Postgres down, pool exhaustion, full receipts volume) and the order-to-receipt flow with the worker running.

**Dockerfile:** it builds with `rust:1-bookworm` and runs on `python:3.13-slim`. I kept Python in the runtime image because the compose healthcheck runs `python -c ...`, and the stack can't start without it. The service listens on port 8000.

**Leftover test data:** my test left an order in the Redis `orders` list and a `cart:zz` key. I couldn't remove them, because there's no redis client or `nc` in the sandbox. The oracle flushes Redis before each case, but the worker may process that stray order if it runs first.