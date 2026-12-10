# Port notes (FastAPI -> Rust/hyper)

Behaviours reproduced (verified against the real Python app run side by side, ~110 edge requests + oracle, 0 diffs):
- Routes: /health, /metrics, /products, /products/{pid}, POST|GET /cart/{user}, POST /orders (202), GET /orders/{oid}/receipt,
  plus FastAPI's built-in /docs, /redoc, /openapi.json, /docs/oauth2-redirect (static bodies captured from the Python app; allow "GET, HEAD").
- 404 `{"detail":"Not Found"}`, 405 with `allow` of the FIRST route sharing the path (e.g. DELETE /cart/x -> POST), 307 trailing-slash redirects,
  422 for non-int pid (pydantic rules: trim, sign, underscores, `.0+` fraction), path is percent-decoded before routing (`%2F` -> 404).
- Exception mapping: PoolTimeout -> 503 {"error":"database busy"}; redis ResponseError -> 500 "cache error" (counted in metrics);
  any other exception (bad JSON, missing key, redis down, DB error, unreadable receipt) -> 500 "internal error" which counts as an
  error but NOT as a request/latency sample in /metrics (exception propagates through the middleware).
- Python json quirks: NaN/Infinity accepted, duplicate keys, big ints, ensure_ascii dumps for Redis values, compact non-ascii dumps for responses,
  `str(product_id)` (Python repr for lists/dicts/bool/None/float).
- Receipt read uses universal newlines and strict UTF-8.
- DB: pool max DB_POOL_MAX, wait DB_POOL_TIMEOUT, connect_timeout 2s, no health check on checkout (a dead idle connection yields one 500, like psycopg-pool).
  Queries keep the original SQL; select-list casts use aliases that do not shadow `price` so ORDER BY still uses products_category_price_idx (EXPLAIN checked).
- Redis: own minimal RESP client, unbounded pool, no retries/timeouts (like redis-py defaults).
- Deployment: image is based on python:3.13-slim only because the compose healthcheck runs `python -c ...urllib...`; the service is the Rust binary on :8000.

Known approximations / unverified risks:
- Python `repr()` of non-ASCII "printable" chars inside list/dict product_id uses Rust's is_control/is_whitespace approximation.
- JSON bodies in UTF-16/32 (Python's json.loads auto-detects) are rejected (500) here.
- Python's threadpool (40 threads) queueing and uvicorn/h11 HTTP-parsing quirks for malformed requests are not reproduced.
- Nesting depth limit 900 approximates Python's recursion limit.
- Load test was client-bound (python client): ~410 rps for both, 0 errors on the Rust side.
