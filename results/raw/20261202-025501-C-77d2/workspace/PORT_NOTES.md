# Port inventory

| Behaviour | Python contract |
|---|---|
| `GET /health` | `200 {"status":"ok"}`; independent of dependencies. |
| `GET /products` | Last `category` query value, default `cat-1`; empty is not default. Run the unchanged price-ordered LIMIT 20 query, no tie-breaker. JSON array with integer id, string name, float price; no rows is `[]`. |
| `GET /products/{pid}` | Pydantic integer coercion from the decoded segment. 422 `{"detail":[{"type":"int_parsing","loc":["path","pid"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":…}]}` when invalid. Hold the same DB lease for `pg_sleep(0.05)` and the lookup. JSON has id, name, float price, category; absent id is 404 `{"detail":"Not Found"}`. |
| `POST /cart/{user}` | Decode raw JSON regardless of Content-Type. `HSET cart:{user}` at Python `str(body["product_id"])` with Python `json.dumps(body)` (whole body, default separators, ASCII escaping). Then separate `EXPIRE` 3600 on entire hash; success `200 {"ok":true}`. Malformed/empty JSON, non-object, missing field -> generic 500. Product id not type checked. |
| `GET /cart/{user}` | HGETALL + parse each value; missing cart is `{}`. Invalid stored JSON -> generic 500; JSON response rejects nonfinite numbers. No TTL refresh. |
| `POST /orders` | Raw JSON as above, required keys `user_id` and `items` but no type validation. UUID v4, LPUSH `orders` of Python JSON object in id/user_id/items order. `202 {"id":…, "status":"queued"}`. No direct DB or file writes; worker owns that work including handling full volume. |
| `GET /orders/{oid}/receipt` | Read `{RECEIPTS_DIR}/{oid}.txt`, existence check first (404 `{"detail":"receipt not ready"}`), then UTF-8 text with universal newlines, `text/plain; charset=utf-8`. Existing but unreadable/non-UTF8 -> generic 500. No writes even when full. |
| `GET /metrics` | Key is first path segment or `root`, including misses/redirects/docs. Counts and errors for handled responses, including handled 5xx. Unhandled exception increments errors only (route omitted until first handled response). Most recent 500 durations; upper median and index `int(n*.95)-1`, including negative indexing, rounded to one decimal. Snapshot excludes current request. LLEN orders, orders:processing, orders:failed in sequence; first exception yields `queue.error` with Redis error string. |
| DB pool | Startup opens without waiting; min 1, max configured; threaded requests wait configured timeout while checking out, not while querying; connection timeout 2 sec, no checkout health probe. Checkout timeout is handled `503 {"error":"database busy"}`. SQL/connection failure after checkout is generic 500, bad connections discarded, DB outage retried in background. SQL uses implicit transactions committed/rolled back on lease return. |
| Redis errors | Server ResponseError (e.g. WRONGTYPE/OOM) handled `500 {"error":"cache error"}`; connection/protocol failures generic 500. Commands use UTF-8, lazy connections. POSTs call sync Redis on event loop; concurrent POST writes serialized after reading bodies. |
| Unhandled exceptions | `500 {"error":"internal error"}`; no framework validation responses for hand-parsed POST bodies. |
| Routing | Decoded case-sensitive path; single nonempty segment for path parameters. Unknown -> JSON 404; wrong method (including HEAD/OPTIONS) -> JSON 405, `Allow` from first matching route, HEAD body suppressed on wire. Alternate trailing slash form -> 307 Location if a route matches there, including partial matches. JSON content-type application/json; redirects empty. |
| Framework routes | GET /openapi.json, /docs, /docs/oauth2-redirect, /redoc with standard FastAPI schemas and HTML. |
| Config/deploy | Required DB_HOST, DB_NAME, DB_USER, DB_PASSWORD, REDIS_URL; DB_PORT 5432, DB_POOL_MAX 10, DB_POOL_TIMEOUT 3 seconds, RECEIPTS_DIR /data/receipts, LOG_LEVEL INFO. RECEIPT_CACHE is worker-only. Port 8000; compose healthcheck invokes `python` with urllib, so supply that executable in runtime image. |

## Oracle

Use the supplied unchanged `oracle/dev.jsonl` and normalization. It includes traffic, validation, Redis WRONGTYPE and outage, DB outage and pool exhaustion, as well as the unchanged worker against a full receipts volume.

### Verification

- Baseline self-check: Python vs. Python, 33 cases, zero differences. A temporary Python candidate with changed order status/content type, a changed error body, an off-by-one metrics count, and missing cart expiry produced 38 differences across status, body, headers, and side effects. The temporary candidate was removed.
- Final release image replay: 33 cases, zero differences across status, body, headers, side effects, transport, and harness. This includes cart WRONGTYPE, Redis and Postgres outages and recovery, 12-way DB pool exhaustion, and the worker with a full receipts volume.
- `cargo test --locked`: five tests covering Python-style JSON, product ID coercion, and metrics arithmetic/exception bookkeeping. Supplemental direct checks exercised built-in docs/HEAD/redirects, duplicate query values, empty and non-object request bodies, UTF-16 JSON, and a malformed stored cart. A Redis check killed only the test API's idle socket, then verified the next cart POST, exact stored bytes, and 3600-second TTL.
- No throughput or resource-usage claims: no matched production benchmark was run.

The oracle validates the supplied deployment's plain TCP Redis configuration. Outside that configuration, TLS/Unix Redis use the Rust client's transport (including its idle-socket and connection-error behavior), and the port does not emulate all redis-py-specific URL options. Native HTTP libraries also differ on malformed HTTP at the transport layer; the API behavior above concerns requests delivered to the app.

Build from this directory with `docker build -t shopfront-rust .`. Deploy the image in the existing `api` slot; no environment, network, healthcheck, or volume changes are needed. The `python` executable in the image is only for the unchanged Compose healthcheck.
