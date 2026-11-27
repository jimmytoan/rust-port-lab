# Port notes

Behaviours reproduced from main.py / FastAPI defaults:
- Routes: GET /health, /metrics, /products, /products/{pid}, GET+POST /cart/{user}, POST /orders (202), GET /orders/{oid}/receipt (text/plain).
- FastAPI bodies: 404 `{"detail":"Not Found"}`, 405 `{"detail":"Method Not Allowed"}` + Allow of the first partially matching route, 422 int_parsing for bad pid, 307 slash redirect.
- Unhandled exceptions (bad JSON, missing keys, redis connection errors, DB errors) -> 500 `{"error":"internal error"}`; metrics count `errors` but not `count`/latency (exception passes through the middleware).
- Redis ResponseError (WRONGTYPE, OOM) -> 500 `cache error` (counted normally). Pool timeout (3s) -> 503 `database busy`.
- Pool: max DB_POOL_MAX, wait DB_POOL_TIMEOUT, one connection opened at startup (min_size=1), idle connections not health-checked (so first request after DB restart is a 500, as in Python).
- Cart/order JSON stored with Python json.dumps formatting; hash field is Python `str(body["product_id"])`.
- Receipts read with universal-newline translation.
- Image provides a `python` symlink to the binary that performs the compose healthcheck (`python -c urllib...` is in compose.yaml, which may not change).
Known unobserved diffs: log format; Python-only JSON extensions (NaN, huge ints) approximated.
