# Port notes
- Hand-rolled routing mirrors FastAPI/Starlette: 404 {"detail":"Not Found"}, 405 + Allow (POST route is defined first for /cart/{user}, so e.g. PUT -> Allow: POST), 307 slash redirects, 422 for non-int pid, HEAD/OPTIONS -> 405.
- Unhandled exceptions (bad JSON, missing keys, redis connection errors, SQL errors) -> 500 {"error":"internal error"}, counted in metrics `errors` only (no count/latency), as in the middleware.
- Redis server error replies -> 500 {"error":"cache error"}. PoolTimeout (3s) -> 503 {"error":"database busy"}; pool max 10.
- Dead idle PG connection fails its first query (500) like psycopg_pool, then is discarded.
- Known unverified differences: NaN/Infinity JSON literals (Python accepts, we 500), JSON nesting depth limits, pid strings like "1e3" (guessed pydantic lax parsing), invalid UTF-8 data.
- Query plans: SQL text unchanged except select-list casts (id::int8, price::float8) and `id = $1::int8` (int4=int8 cross-type, index still usable).
