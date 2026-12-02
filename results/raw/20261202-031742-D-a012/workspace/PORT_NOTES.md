# Python → Rust behaviour inventory

| Behaviour | Existing contract |
|---|---|
| GET `/health` | 200 JSON `{"status":"ok"}`, independent of dependencies. |
| GET `/products` | Last decoded `category` query value wins; absent is `cat-1`, empty is not absent. Exact SQL filter, ascending price, LIMIT 20, no tie-breaker. JSON array of `{id,name,price}` with numeric float price. Unknown category returns `[]`. |
| GET `/products/{pid}` | Pydantic integer-from-string validation (422 `detail` array with `int_parsing`, `loc: ["path","pid"]`, message and original input). Holds one DB transaction/connection across `pg_sleep(0.05)` then lookup. JSON `{id,name,price,category}` or 404 `{"detail":"Not Found"}`. |
| POST `/cart/{user}` | `request.json()` regardless of Content-Type; requires indexable object with `product_id`, otherwise generic 500 (not 422). Field is Python `str(product_id)` including non-string IDs. HSET `cart:{user}` with the entire original decoded body serialized by Python `json.dumps`, then separate EXPIRE 3600 (including overwrites); 200 `{"ok":true}`. |
| GET `/cart/{user}` | HGETALL, parse each hash value as JSON, return field → value object, `{}` if absent. Corrupt value gives generic 500. |
| POST `/orders` | Reads arbitrary JSON ignoring Content-Type; missing `user_id`/`items`, empty, invalid JSON or non-object root is generic 500. No type checks on fields. UUID v4, LPUSH `orders` with JSON `{id,user_id,items}` (no TTL, drops extra fields); 202 `{"id":...,"status":"queued"}`. API does not create DB records or files; unchanged worker drains queue. |
| GET `/orders/{oid}/receipt` | Reads existing `${RECEIPTS_DIR}/${oid}.txt` as strict UTF-8 text, universal newlines; 200 `text/plain; charset=utf-8`, even for empty file. Missing or existence check failure: 404 `{"detail":"receipt not ready"}`. Open/read/decode failure after existence check: generic 500. Full volume doesn't prevent reads or queue acceptance. |
| GET `/metrics` | Snapshot of completed dispatches grouped by first decoded path component (empty → `root`), counters from process start. Last 500 latencies; median uses index n/2; p95 uses index floor(n*.95)-1 (for n=1, Python `-1`); round to tenths. Self request not counted until after response construction. |
| Metrics errors | Handled 5xx increment count and errors and record latency; generic uncaught exceptions increment errors only and don't create a latency series. 4xx count but aren't errors. |
| Metrics queue | Three sequential LLEN of `orders`, `orders:processing`, `orders:failed`; any error replaces whole queue with `{"error":str(exc)}`, status stays 200. `queue` overrides any path bucket with the same name. |
| DB pool startup | Opens asynchronously with min 1, max `DB_POOL_MAX`; health still served. 2 s connect timeout, retry with backoff. |
| DB exhaustion/offline | Requests waiting for a pool connection past `DB_POOL_TIMEOUT` get 503 `{"error":"database busy"}`. Errors during SQL/transaction on acquired connection get generic 500. |
| Redis server errors | `ResponseError` (e.g. WRONGTYPE/OOM) → 500 `{"error":"cache error"}`; first failed command aborts remaining commands. |
| Redis connection errors | Lazy connections; connectivity/protocol errors are unhandled → 500 `{"error":"internal error"}` except metrics. |
| Generic errors | JSON 500 `{"error":"internal error"}`. Uvicorn logs the exception and may close connection. |
| HTTP routing | Unknown route 404 JSON `{"detail":"Not Found"}`; first path match with wrong method gives 405 JSON `{"detail":"Method Not Allowed"}` with `Allow` from that route (POST for `/cart/{user}`); no implicit HEAD for FastAPI business routes. Slash variants redirect 307 with absolute Location if a matching route exists. |
| Framework routes | GET/HEAD `/docs`, `/redoc`, `/docs/oauth2-redirect` (HTML) and `/openapi.json` (JSON), provided by FastAPI defaults. |
| Representation | Compact UTF-8 JSON (`application/json`), plain text and HTML use UTF-8 charset. JSON writes to Redis use Python's spaces and ASCII escapes. |
| Configuration | Mandatory `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `REDIS_URL`; defaults `DB_PORT=5432`, `DB_POOL_MAX=10`, `DB_POOL_TIMEOUT=3` seconds, `RECEIPTS_DIR=/data/receipts`, `LOG_LEVEL=INFO`. `RECEIPT_CACHE` is worker-only. Binds 0.0.0.0:8000. Compose health check uses `python -c`, retained in runtime image. |

The supplied corpus covers the business routes, wrong method/unknown route, invalid IDs, missing keys/malformed JSON, wrong-type Redis key, concurrency, dependency outages, pool exhaustion and the full receipts volume (including the unchanged worker). Normalisation rules are unmodified.

## Verification

- Unchanged Python built as the candidate: 33/33 cases matched (oracle self-comparison).
- Rust candidate: 33/33 cases matched, with zero status, body, header, side-effect, transport, or harness differences. The first Rust replay exposed the database-down transition: Python checks out its stale idle connection without a ping, producing one SQL-level 500 before the pool begins returning 503s. The Rust pool now preserves that distinction.
- `cargo test --locked`: four tests for route/method matching, integer path validation, and JSON/Redis encoding edge cases.
- Additional local old/new HTTP comparison: 15 requests matched exactly on status, raw body, Content-Type, Allow, and Location. This included the generated documentation routes, HEAD, a slash redirect, integer coercion and overflow past bigint, and empty, null and array request bodies.

### Load test (64 connections, 20 seconds)

| Metric | Python, 1 worker | Rust |
|---|---:|---:|
| Requests/s | 828.0 | 950.3 |
| p50 / p99 latency | 84.9 / 183.5 ms | 58.1 / 159.9 ms |
| 5xx or transport errors | 0 | 0 |
| CPU seconds per 1,000 requests | 0.977 | 0.150 |
| Peak memory | 61.0 MB | 6.2 MB |
| Cold start | 1447 ms | 143 ms |

The replay verifies the supplied compose configuration, not alternate Redis TLS or libpq-specific settings. This port uses Hyper, tokio-postgres and redis-rs: exact protocol rejection/keep-alive behaviour, reconnect timing and library-specific Redis connection error strings in `/metrics` can differ. The JSON codec covers non-finite numbers and wide ints, but rejects isolated Unicode surrogates (which Python can accept and escape into Redis). These are outside the zero-difference corpus; its normalisation rules were not changed.
