# Port notes
Quirks kept identical to the Python/FastAPI service:
- Unhandled exceptions (bad JSON, missing keys, non-object body, Redis connection errors, DB errors) -> 500 `{"error":"internal error"}`; counted in /metrics `errors` only (not `count`/latency), because the middleware sees the exception.
- Redis server error replies (WRONGTYPE, OOM) -> 500 `{"error":"cache error"}`, counted normally.
- Pool: max 10, 3s wait -> 503 `{"error":"database busy"}`; one warm connection at start; a stale idle connection yields 500 first (as psycopg pool does).
- 405 `Allow` is the first declared route matching the path (e.g. /cart/{user} -> POST).
- 422 body for non-integer product id; trailing-slash 307 redirects; receipts read with universal newlines.
- Runtime image is python:3.13-slim only because the compose healthcheck runs `python -c`.
Oracle: 33 cases, 0 diffs.
Not exercised by the corpus (best effort): ints beyond u64 in JSON bodies, pydantic int edge forms ("+5", "5.0").
