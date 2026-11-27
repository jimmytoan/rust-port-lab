# Port notes

Routes: GET /health, /metrics, /products, /products/{pid}, /cart/{user} (GET/POST), POST /orders (202), GET /orders/{oid}/receipt.
Reproduced quirks:
- Unhandled errors (bad JSON, missing keys, redis connection errors, db query errors) -> 500 `{"error":"internal error"}`; counted in `errors` but not `count`/latency (so route can be missing from /metrics), as in the Starlette middleware stack.
- Redis server error replies -> 500 `cache error`; PoolTimeout -> 503 `database busy` (pool max 10, wait 3s, one connection kept open like min_size=1, no health check at checkout).
- 404/405 bodies, 405 Allow = methods of the first path-matching route, 307 trailing-slash redirects, 422 int_parsing for `/products/{pid}`.
- `str(product_id)` and `json.dumps` follow Python formatting (pyjson.rs). Receipts read in text mode (newline translation, invalid UTF-8 -> 500).
- Compose healthcheck calls `python -c ...urlopen(...)`; the image symlinks `python` to the binary, which acts as an HTTP GET probe in that case.

Known, unported (not in corpus): FastAPI /docs, /redoc, /openapi.json; Python-only JSON extensions (NaN/Infinity literals); logging output.
