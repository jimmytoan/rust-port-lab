# Port notes

Behaviours reproduced (FastAPI quirks): 404/405 `{"detail":...}` (405 Allow = first registered route for the path, so `/cart/{u}` -> POST),
HEAD/OPTIONS -> 405, trailing-slash 307 redirect, 422 for non-int pid, %2F in path decoded before routing (-> 404),
bad JSON / missing keys / non-dict body -> 500 `internal error` (counted in metrics errors but not count/latency, as Starlette's outer handler),
redis server errors -> 500 `cache error`, redis down -> 500 `internal error`, PoolTimeout (3s, max 10) -> 503 `database busy`,
stale idle pooled connection -> 500 on first request after DB stop (pool pre-opens 1 connection, min_size=1), receipts read with universal newlines.
Deployment: compose healthcheck runs `python -c ...` inside the api container, so the image installs python3 + python-is-python3.
Queries: ORDER BY uses table column `price` (output aliased `pf`) so the price index is still used; `id = $1::bigint` casts the parameter only.

Known unverified: pydantic int grammar edge cases ("1_0", unicode digits), NaN/Infinity JSON literals, integers > u64 in cart bodies, python float repr for exotic values.
