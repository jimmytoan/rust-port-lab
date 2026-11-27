# Port notes

Behaviours reproduced (all quirks kept):
- Routes: GET /health, /metrics, /products, /products/{pid:int}, GET+POST /cart/{user}, POST /orders (202), GET /orders/{oid}/receipt (text/plain).
- 404 `{"detail":"Not Found"}`; 405 `{"detail":"Method Not Allowed"}` + Allow of first route matching the path (POST for /cart/{user}); trailing-slash 307 redirect; 422 body for non-int pid.
- Unhandled exceptions (bad/missing JSON, missing keys, redis connection errors, DB query errors) -> 500 `{"error":"internal error"}` and counted in `errors` only (ServerErrorMiddleware sits outside the metrics middleware, so no count/latency sample).
- Redis ResponseError (WRONGTYPE, OOM) -> 500 `{"error":"cache error"}` (counted normally). Pool timeout -> 503 `{"error":"database busy"}`.
- Cart/order payloads are stored with Python `json.dumps` formatting (", " / ": ", ensure_ascii); hash field is Python `str(product_id)`.
- DB pool: max DB_POOL_MAX, wait DB_POOL_TIMEOUT, connect_timeout 2s, one warm connection at start (min_size=1), dead idle connections are used and fail with 500 like psycopg_pool.
- Receipts read with universal newlines; directory/non-UTF8 -> 500.
- Healthcheck: compose runs `python -c ...urlopen(...)`; image symlinks `python` to the binary, which acts as a tiny GET /health shim.

Gotchas: `price::float8` must be aliased (not named `price`) or ORDER BY price binds to the output column and loses the (category, price) index.

Not replicated: FastAPI's 40-thread sync threadpool limit; log output; NaN/Infinity tokens in request JSON.
