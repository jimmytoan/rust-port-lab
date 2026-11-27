# Port notes

Rust (axum + tokio-postgres + redis) port of the FastAPI shopfront api. Single fallback handler does manual routing to mimic Starlette:
404/405 `{"detail":...}` (405 Allow = first partially matching route's method), 307 trailing-slash redirects, 422 for non-int `/products/{pid}`.

- Generic exceptions (bad JSON, missing keys, redis connection errors, PG query errors, unreadable receipt) -> 500 `{"error":"internal error"}`;
  counted only in `errors` (not count/latency) in /metrics, as ServerErrorMiddleware bypasses the metrics middleware.
- Redis server replies (OOM, WRONGTYPE) -> 500 `{"error":"cache error"}`; pool timeout (3s) -> 503 `database busy`.
- PG pool: max DB_POOL_MAX, timeout DB_POOL_TIMEOUT, stale idle connections are used unchecked (first request after DB restart = 500, like psycopg_pool).
- Cart values / orders written with Python `json.dumps` formatting.

Known, deliberately not reproduced: FastAPI `/docs`, `/redoc`, `/openapi.json`; NaN/Infinity JSON literals accepted by Python; integers beyond u64 in bodies.
Runtime image is python:3.13-slim only because compose healthcheck runs `python -c`.
