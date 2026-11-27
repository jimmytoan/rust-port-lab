# Port notes

Routes: GET /health, GET /metrics, GET /products, GET /products/{pid}, POST+GET /cart/{user}, POST /orders, GET /orders/{oid}/receipt.
Routing is manual to match Starlette: 404 `{"detail":"Not Found"}`, 405 with Allow of the first path-matching route (cart -> POST), 307 for trailing slash, 422 for bad pid.

Quirks kept:
- Unhandled errors (bad JSON, missing key, Redis down, SQL error, unreadable receipt) -> 500 `{"error":"internal error"}`; they bump `errors` but not `count`/latency in /metrics.
- Redis server errors (OOM, WRONGTYPE) -> 500 `{"error":"cache error"}` and are counted normally.
- DB pool: max DB_POOL_MAX, wait DB_POOL_TIMEOUT, then 503 `{"error":"database busy"}`; idle connections are not health-checked at checkout (first query on a dead one is a 500).
- Receipt read translates newlines like Python text mode.
- Image includes `python` only because compose healthcheck calls it.

Not covered: NaN/Infinity JSON literals (Python accepts, this port gives 500), exotic pydantic int formats.
