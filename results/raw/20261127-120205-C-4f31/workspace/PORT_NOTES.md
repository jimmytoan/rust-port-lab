# Port notes

Behaviours reproduced (FastAPI 0.115 / starlette):
- Routes: GET /health, /metrics, /products, /products/{pid}; GET+POST /cart/{user}; POST /orders; GET /orders/{oid}/receipt.
- 404 `{"detail":"Not Found"}`, 405 `{"detail":"Method Not Allowed"}` + Allow, 307 slash redirect, 422 for non-int pid.
- Unhandled exceptions (bad JSON, missing keys, redis connection errors, DB errors, unreadable receipt) -> 500 `{"error":"internal error"}`;
  in /metrics these only bump `errors`, not `count`/latency (exception propagates through the BaseHTTPMiddleware).
- Redis ResponseError (WRONGTYPE, OOM) -> 500 `{"error":"cache error"}` (counted normally). PoolTimeout -> 503 `{"error":"database busy"}`.
- Pool: max DB_POOL_MAX, wait DB_POOL_TIMEOUT, connect_timeout 2s; dead idle connections are not pre-checked (like psycopg_pool).
- Receipt read uses universal newlines like Python text mode.
- Runtime image is python:3.13-slim only because compose healthcheck invokes `python`.

Known gaps (not exercised by corpus): FastAPI /docs, /redoc, /openapi.json; pydantic's exact int-parsing edge cases;
Python-only JSON extensions (NaN/Infinity); HEAD handling.
