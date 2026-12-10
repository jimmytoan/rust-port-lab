# Port notes
Routes/quirks reproduced: FastAPI 404/405 ({"detail":...}, Allow = first partial-match route, so /cart/{user} -> "POST"), HEAD -> 405,
trailing-slash 307 redirect, 422 int_parsing body for /products/{pid}, unhandled errors -> 500 {"error":"internal error"} (counted as
error only, no count/latency, like the Python middleware), redis ResponseError -> 500 {"error":"cache error"}, pool timeout -> 503
{"error":"database busy"}. Python-style json.dumps / str() for Redis payloads and hash fields. Receipt read uses universal newlines.
Pool: max DB_POOL_MAX, wait DB_POOL_TIMEOUT, one connection opened at startup (min_size=1), no liveness check at checkout (first query on a dead
connection -> 500 like psycopg_pool). Queries: same SQL; `price::text AS price_txt` only in select list (ORDER BY price still the column).
Runtime image is python:3.13-slim because compose healthcheck runs `python -c urllib...`.
Known unverified risks: NaN/Infinity JSON bodies (Python accepts, Rust 500s); pydantic int edge syntax (underscores, exponents);
invalid-UTF8 percent paths; Python was not runnable locally for a load comparison.
