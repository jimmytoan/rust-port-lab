# Port notes

Behaviours reproduced (all verified with the oracle, 33 cases, 0 diffs):
- Routes/methods/405 `Allow`, 404 `{"detail":"Not Found"}`, 422 for non-int `/products/{pid}`, 307 slash redirects.
- Unhandled exceptions (bad JSON, missing keys, Redis connection errors, Postgres errors) -> 500 `{"error":"internal error"}`;
  counted in `errors` only (not in count/latency), as the Python middleware sees the raw exception.
- Redis server error replies -> 500 `{"error":"cache error"}` (counted normally). Pool timeout (3s, max 10) -> 503 `database busy`.
- Stale idle DB connections are used without a check (first request after DB loss gives 500, as psycopg_pool does).
- Python-style `json.dumps` / `str()` used for the cart field name and the stored JSON.
- Receipts read with universal-newline translation.
- Image provides `python` (symlink to the binary) answering `python -c ...` so the unchanged compose healthcheck works.

Known unreproduced edges: NaN/Infinity in JSON bodies, integers > u64 in bodies (Python keeps them exact), non-UTF-8 hash keys.
Do not select `price::text`/`id::int8` in SQL: it makes Postgres pick a ~55ms plan; decode numeric natively instead.
