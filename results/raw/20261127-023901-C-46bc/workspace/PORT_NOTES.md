# Port notes
Rust (axum/tokio-postgres/redis-rs) port of source/main.py. Oracle: 0 diffs on dev corpus.
Quirks kept: unhandled errors (bad JSON, missing keys, redis down, DB errors) -> 500 {"error":"internal error"} and count only in `errors` metric (not count/latency);
redis ResponseError -> 500 "cache error"; PoolTimeout -> 503; cart Allow header for wrong method is "POST" (first registered route);
receipt read uses universal newlines (\r\n -> \n); pool prewarmed with 1 conn, stale conn gives 500 once then discarded; 307 slash redirects.
Not ported: FastAPI /docs, /redoc, /openapi.json routes. Image includes python3 only because compose healthcheck calls `python`.
