# Behavior inventory

The Python source and its pinned framework are the reference. JSON responses use `application/json`; receipt successes use `text/plain; charset=utf-8`. FastAPI emits compact UTF-8 JSON; Python queue/hash values instead use `json.dumps` (ASCII-escaped, spaces, insertion order).

| Behavior | Contract and side effects |
|---|---|
| GET `/health` | 200 `{"status":"ok"}`, independent of all dependencies. |
| GET `/metrics` | 200, per first decoded path component (empty = `root`) fields `count`, `errors`, `p50_ms`, `p95_ms`. Last 500 successful middleware samples, including handled errors; upper middle for p50, `int(n*.95)-1` for p95 (including negative indexing), rounded to 1 decimal. Generic exceptions increment only errors; route does not appear until it has a sample. This request is recorded after taking its snapshot. `queue` is LLEN of `orders`, `orders:processing`, `orders:failed` in order mapped to corresponding `orders_pending`, `orders_processing`, `orders_failed`; any failure replaces all three with `error` string. |
| GET `/products` | Last `category` query value, default `cat-1`; empty is not the default. 200 array of `id` integer, `name` string, `price` float. SQL price ascending, limit 20, no tie-breaker; missing category returns `[]`. Transactional read. |
| GET `/products/{pid}` | Pydantic integer path conversion (422 detail array with `type`, `loc`, `msg`, `input` on failure); connection held through 50ms `pg_sleep` and lookup in the same transaction; 200 `id,name,price,category`, 404 `{"detail":"Not Found"}` if no row. |
| POST `/cart/{user}` | Manual JSON parsing regardless of Content-Type, field `product_id` required, no model validation. `HSET cart:{user} str(product_id) json.dumps(body)`, then separate `EXPIRE` 3600; overwrite existing field only, refresh TTL. 200 `{"ok":true}`. |
| GET `/cart/{user}` | `HGETALL`, parse JSON per hash value, 200 object (empty for missing key); malformed stored JSON or JSON response serialization failure is generic 500. |
| POST `/orders` | Manual JSON, requires `user_id` and `items` but allows any JSON types for those. Discards other fields. `LPUSH orders` serialized `id,user_id,items`, UUID v4 string, no TTL. 202 `{"id":...,"status":"queued"}`. The worker, not API, writes the database order and file. |
| GET `/orders/{oid}/receipt` | Read `<RECEIPTS_DIR>/<oid>.txt` as UTF-8 universal-newline text. Missing/failed existence check: 404 `{"detail":"receipt not ready"}`. Read error after successful existence check: generic 500. Empty and partial files are served as present; no writes, so full-volume effects come from worker. |
| Framework routes | GET `/openapi.json`, `/docs`, `/docs/oauth2-redirect`, `/redoc`. Starlette registers HEAD with these GETs but not with FastAPI application GET routes. |
| Routing failures | 404 `{"detail":"Not Found"}`; 405 `{"detail":"Method Not Allowed"}` with Allow of first partially matching route (POST for cart). Trailing slash alternate matching uses 307 empty response and absolute Location, preserving query. |
| Invalid POST body | Empty, invalid JSON, wrong container type, or missing required key → generic 500 `{"error":"internal error"}` (not 422); no writes if required key access fails. |
| Redis command errors | Redis server response errors → 500 `{"error":"cache error"}`; connection/transport/decode errors → generic 500; metrics handles either inline. Commands stop at first failure, so a preceding HSET can persist on EXPIRE failure. |
| Postgres errors | Pool checkout timeout → 503 `{"error":"database busy"}`; errors using a checked-out connection → generic 500. Bounded pool, starts asynchronously with min 1, max from config; disconnected connections replaced and connection establishment retried. Health remains available when DB is down. |
| Transport | Uvicorn binds 0.0.0.0:8000, one worker, 5-second keep-alive default, no Uvicorn access log; application middleware logs completed requests. Compose health check runs `python -c` with urllib. |
| Configuration | Required `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `REDIS_URL`; `DB_PORT=5432`, `DB_POOL_MAX=10`, `DB_POOL_TIMEOUT=3` seconds, connection timeout 2 seconds; `RECEIPTS_DIR=/data/receipts`, `LOG_LEVEL=INFO`. `RECEIPT_CACHE` ignored by API. |

## Oracle

Using supplied recorded `oracle/dev.jsonl` and unchanged `oracle/RULES.md`.

- Reference image vs reference: 33 cases, zero differences.
- Canary run (then reverted): changed order status, Allow, receipt detail, metrics count, and cart TTL. Detected 8 status, 5 body, 1 header and 9 side-effect differences. A health-status canary was rejected by the readiness gate, so status was tested on orders instead.
- First Rust replay: the first read after stopping Postgres differed. The original pool gave the caller its already-open idle connection; the first statement failed (500), and the next checkout timed out (503). Removing the checkout probe preserved that distinction.
- Final Rust replay: **33 cases, 0 differences** (status, body, headers, side effects, transport, and harness). Includes Redis unavailable/recovered, Redis wrong key type, Postgres unavailable/recovered, pool exhaustion, and a full receipts volume.
- `cargo test --locked`: six tests covering Python JSON/Redis formatting, pid coercion, and metrics arithmetic/window/error accounting. `tests/probe.py OLD_PORT RUST_PORT` passed on fresh local processes: empty and wrong-shaped bodies, duplicate query parameters, redirects/HEAD/docs, malformed cached values, raw Redis bytes for unusual JSON, and missing/empty/unreadable receipts.

## Deployment and coverage limits

Build the replacement image with `/work` as the build context. The final image runs the Rust binary, and retains the Python standard library so the existing compose healthcheck works unchanged. No Python application or application dependencies are installed in the final image.

The replay verifies the supplied stack and fault cases, not arbitrary protocol behavior. Hyper transport differs from Uvicorn (e.g. idle keep-alive policy and malformed HTTP handling); library-level connection retry schedules and diagnostic logs are also not identical. No performance claims are made; no matched production load benchmark was run.
