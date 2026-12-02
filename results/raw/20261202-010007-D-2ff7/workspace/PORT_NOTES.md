# Python → Rust port

## Behaviour inventory (before implementation)

| Behaviour | Python contract |
|---|---|
| `GET /health` | 200 compact JSON `{"status":"ok"}`, independent of dependencies. |
| `GET /products` | Optional query string `category` defaults to `cat-1`; last repeated value wins, empty is not missing. Exact SQL filter, order by numeric price, limit 20; non-deterministic ties. 200 JSON array of id (integer), name (string), price (float). |
| `GET /products/{pid}` | Path integer validated before DB checkout (422 `detail` array with `type`, `loc`, `msg`, `input`); sleep in Postgres 50ms on same checked-out connection then select; 200 id/name/price/category in that order, or 404 `{"detail":"Not Found"}`. |
| `POST /cart/{user}` | Reads JSON regardless of Content-Type. Required only by key access: `product_id`. Hash field is Python `str(product_id)`. HSET whole JSON (Python dumps) to `cart:<user>`, then EXPIRE 3600 separately. Updates replace; success 200 `{"ok":true}`. |
| `GET /cart/{user}` | HGETALL `cart:<user>`, decode each JSON value, return object with string keys; missing hash yields `{}`. Bad stored JSON is an internal error. |
| `POST /orders` | Reads JSON regardless of Content-Type; requires keys `user_id`, `items`, otherwise unvalidated. Generate UUID v4 then LPUSH JSON containing id/user_id/items to `orders`; 202 `{"id":...,"status":"queued"}`. No direct DB/file writes; worker handles those. |
| Body errors | Malformed, empty, non-object or missing indexed key → 500 internal error (not framework body validation), no cache write. Extra fields kept for cart, discarded for orders. |
| `GET /orders/{oid}/receipt` | Single-segment id; test existence of `<RECEIPTS_DIR>/<oid>.txt`; missing → 404 `{"detail":"receipt not ready"}`. Otherwise read UTF-8 with universal newlines, 200 `text/plain; charset=utf-8`. Read failures → 500. Full volume affects worker; API still queues and reads, including empty/partial existing files. |
| Metrics accounting | Route key first decoded path segment or `root`; successful/handled response increments count and stores elapsed ms (last 500); 5xx increments errors; unhandled exceptions increment errors only. Redirects/404/405 count. Logs request method/path/status/time for handled responses. |
| `GET /metrics` | Snapshot before counting this request. Sorted samples: index `len/2` p50; `int(len*.95)-1` p95 (including negative index); round 1 decimal. Only routes with samples, count/errors ints. Queue lengths via separate LLEN calls (`orders`, `orders:processing`, `orders:failed`); any failure replaces queue object with `{"error": exception text}`. |
| FastAPI routes | Default `/openapi.json`, `/docs`, `/docs/oauth2-redirect`, `/redoc` accept GET/HEAD; application GET routes do not implicitly accept HEAD. Unknown routes 404 JSON, method mismatch 405 JSON `{"detail":"Method Not Allowed"}` with Allow from *first* matching route (cart POST first). Slash alternate redirects 307 empty body with absolute Location, preserving query. |
| Response formatting | Compact UTF-8 JSON `application/json`, no charset; body field order follows construction. Default transport server/date and content length; HEAD suppresses wire body. |
| Pool failure | Starts without waiting for min 1; grows to `DB_POOL_MAX`, acquisition wait `DB_POOL_TIMEOUT`, connection attempts 2s and background retry. Acquired connections are returned after commit/rollback, bad connections discarded. PoolTimeout handled 503 `{"error":"database busy"}`; query/other DB errors internal. No query deadline. |
| Redis failure | Server ResponseError (e.g. wrong type, OOM) handled 500 `{"error":"cache error"}`. Connection/decoding issues generally unhandled 500 `{"error":"internal error"}`. Health unaffected. |
| Config | `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `REDIS_URL` required; `DB_PORT=5432`, `DB_POOL_MAX=10`, `DB_POOL_TIMEOUT=3` secs, `RECEIPTS_DIR=/data/receipts`, `LOG_LEVEL=INFO`; `RECEIPT_CACHE` unused. Bind 0.0.0.0:8000 with single process. Compose health check requires `python` executable. |

## Replay plan

Use the provided recorded development corpus and unchanged normalisation. It covers normal traffic, bad path/body data, missing records, Redis WRONGTYPE and outage, DB outage/recovery and pool saturation, concurrent writes, worker drain and a full receipts volume. Also inspect framework defaults and exercise cases outside the corpus with focused checks.

- Oracle self-test: Python vs Python, 33 cases, no differences. A temporary mutated copy (410 for missing product, receipt content type, metrics count +1, changed internal error, missing cart TTL) produced 26 differences across all four intended classes. No changes to source or oracle; temporary candidate removed.
- Framework defaults checked against FastAPI 0.115.12 / Starlette routing and Pydantic integer validation. Documentation artifacts captured with the original FastAPI response helpers.

## Port checks and implementation notes

- The runtime image runs the Rust binary on port 8000. The Python base image supplies the unchanged compose health-check executable only; it does not run the API or install the old API's dependencies.
- Keep the 50 ms sleep in Postgres and keep both detail queries inside one checkout and transaction. A stale idle connection is intentionally handed to the first caller: psycopg does not pre-ping by default, and that first query can produce 500 rather than 503. Subsequent checkouts can hit the pool timeout during the outage.
- Do not convert unhandled errors into handled HTTP errors. In particular, a route with *only* unhandled errors is absent from the metrics snapshot, but those errors count once the route has a handled response.
- Final full replay: **33 cases, 0 differences** in status, body, headers, side effects or transport under `oracle/RULES.md`. Faults covered: Redis stop/restart and WRONGTYPE, Postgres stop/restart, exhausted query pool, and full receipts volume with the unchanged worker.
- Five Rust unit tests pass. A separate 30-request local Python-vs-Rust comparison covered docs and HEAD, slash redirects, percent-decoded routing, repeated query parameters, large/coerced integer paths, empty and non-object bodies, UTF-16 JSON, unusual Python JSON values, corrupt and wrong-type cache entries, and receipt newline conversion/decoding/read failures. The cart hash matched byte-for-byte in that comparison.
- These checks establish parity for the tested application contract, not bit-for-bit equivalence of HTTP servers or database drivers. Hyper and Uvicorn can differ on raw malformed HTTP and idle keep-alive; database/cache diagnostic wording and retry scheduling can depend on the driver. The deployment tested uses the supplied Postgres and Redis configuration.

## 20-second load test (64 connections, same limits)

| Metric | Python (1 worker) | Rust |
|---|---:|---:|
| Requests/s | 828.0 | 943.0 |
| p50 (ms) | 84.9 | 68.4 |
| p99 (ms) | 183.5 | 159.2 |
| 5xx or transport errors | 0 | 0 |
| CPU seconds / 1,000 requests | 0.977 | 0.143 |
| Peak memory (MB) | 61.0 | 5.2 |
| Cold start (ms) | 1447 | 210 |
