# Port notes
- Rust (hyper + tokio-postgres + redis-rs) port of FastAPI service; routes incl. FastAPI built-ins (/docs, /redoc, /openapi.json, /docs/oauth2-redirect served from static copies captured from the Python service).
- Own router mimics Starlette: decoded path matching, 405 + Allow (first partial route), 307 slash redirect, HEAD only on built-in doc routes.
- Path `pid` parsed like pydantic lax int (underscores, "1.0", whitespace, 4300-char limit); 422 body replicated.
- Unhandled exceptions (bad JSON, missing keys, redis connection errors, DB errors) -> 500 {"error":"internal error"}, counted in metrics errors only (no count/latency), as in Python middleware. PoolTimeout -> 503, redis ResponseError -> 500 "cache error" (counted normally).
- Pool: max DB_POOL_MAX, wait DB_POOL_TIMEOUT, connect_timeout 2s; idle stale connections are used (-> 500) like psycopg_pool.
- SQL: ORDER BY price uses real column (alias price_s for text cast) so products_category_price_idx is used.
- Image is based on python:3.13-slim because the compose healthcheck runs `python -c urllib...`.
- Known unreplicated edge: JSON bodies with NaN/Infinity or lone surrogates (Python accepts, serde rejects -> 500).
