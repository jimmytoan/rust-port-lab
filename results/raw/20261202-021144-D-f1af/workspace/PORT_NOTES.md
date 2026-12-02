# Shopfront port

The Python implementation and supplied replay corpus are the specification. Responses below are compact UTF-8 JSON (`application/json`) unless noted. No CORS or implicit HEAD support on FastAPI API GET routes.

| Behaviour | Baseline |
|---|---|
| GET `/health` | 200 `{"status":"ok"}`, independent of dependencies. |
| GET `/products` | Last `category` query value, default `cat-1`, empty not default; 200 array of up to 20 `{id,name,price}` objects with integer id and float price, ordered only by price. No cache. |
| GET `/products/{pid}` | Pydantic integer coercion; database `pg_sleep(0.05)` before lookup, same checkout/transaction. 200 `{id,name,price,category}` or 404 `{"detail":"Not Found"}`. |
| Invalid product id | 422 `detail` array with one `int_parsing` (or `int_parsing_size`) error, loc `["path","pid"]`, message and original string input. |
| POST `/cart/{user}` | Request JSON is parsed irrespective of Content-Type. Uses Python `str` of `product_id` as hash field, whole body via `json.dumps` as value. `HSET cart:{user}`, then separate `EXPIRE` 3600, then 200 `{"ok":true}`. No rollback if the second operation fails. |
| GET `/cart/{user}` | `HGETALL`, decode each stored JSON value, return object of string fields to original values. Missing cart `{}`. No TTL refresh. |
| POST `/orders` | Parse raw JSON, copy only `user_id` and `items` without type checks, generate UUID v4 string; `LPUSH orders` with `{"id": ..., "user_id": ..., "items": ...}` serialized with Python defaults. 202 `{id,status:"queued"}`. API does not write orders table or receipt files; worker consumes queue. |
| Empty/malformed JSON, wrong top-level shape, missing fields | Unhandled exception -> 500 `{"error":"internal error"}`; no mutation before required fields are read. |
| GET `/orders/{oid}/receipt` | Read `RECEIPTS_DIR/{oid}.txt` as UTF-8 with universal newline handling, 200 `text/plain; charset=utf-8`; missing -> 404 `{"detail":"receipt not ready"}`. Read/decode error -> generic 500. Full volume does not stop order intake. |
| GET `/metrics` | Per first decoded URL path segment (empty -> `root`), lifetime count and errors, newest 500 latency samples. Sorted upper median and index `int(n*.95)-1` (negative wraps), rounded to 1 decimal. Current request counted only after response creation. `queue` has lengths for `orders`, `orders:processing`, `orders:failed`, or `{"error": "<exception text>"}`. |
| Handled vs unhandled failures | Handled failures count as requests and 5xx errors, with latency. Unhandled errors increment errors only; no metrics key until the segment has a latency sample. |
| Redis server errors | ResponseError -> handled 500 `{"error":"cache error"}` (including wrong key type and OOM). Connectivity errors -> generic 500. `/metrics` catches both. Redis lazy connection and recovery. |
| Postgres failure | Startup does not wait for DB. Min one connection, checkout waits up to configured timeout; idle broken connections discarded, failed connects retried. Checkout timeout -> handled 503 `{"error":"database busy"}`. Errors during statements -> generic 500. No timeout on a checked-out SQL statement. |
| Unknown route / wrong method | JSON 404/405 `detail` `Not Found`/`Method Not Allowed`; 405 `Allow` is from first matching route (cart POST). Slash correction 307 absolute `Location` including query when alternate path matches. |
| Framework routes | `/openapi.json`, `/docs`, `/redoc`, `/docs/oauth2-redirect` with GET/HEAD, original schema and HTML. Uvicorn serves HTTP on all interfaces port 8000, default date/server headers. |
| Deployment | Compose invokes `python` for its health check; retain interpreter in final image, not on the request path. |

| Configuration | Baseline |
|---|---|
| `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` | Required. Connection timeout 2 seconds. |
| `DB_PORT` | `5432`. |
| `DB_POOL_MAX` | `10`, minimum size 1. |
| `DB_POOL_TIMEOUT` | `3` seconds. |
| `REDIS_URL` | Required; Redis URI with decoded UTF-8 responses. |
| `RECEIPTS_DIR` | `/data/receipts`. |
| `LOG_LEVEL` | `INFO`. |
| `RECEIPT_CACHE` | Not read by API. |

## Replay inventory

`oracle/dev.jsonl` already records regular traffic and targeted normal, invalid, missing, concurrent, and failure cases with state setup and teardown. `oracle/RULES.md` defines its comparison and blind spots. It does not cover all framework routes, body shapes, Redis OOM, or keep-alive; targeted tests supplement it where possible.

## Verification

- Before porting, Python-vs-Python replay: **33 cases, zero differences**. A disposable baseline image with deliberately wrong cart status/body/header, missing TTL, and changed Redis error text produced differences in all four comparison classes. The disposable image source was removed; `source/` and the oracle were not changed.
- Initial Rust replay exposed a PostgreSQL shutdown difference: tokio-postgres can notice an idle socket close before checkout, while psycopg hands it out and lets the first SQL operation fail. The port now retains the checkout semantics (first operation on that stale connection can return 500, later exhausted checkouts return 503).
- Final replay: **33 cases, zero differences** in status, body, headers, side effects, transport, or harness. This includes Redis wrong type and outage, database outage/recovery and pool exhaustion, and a full receipts volume with the original worker.
- `cargo test --locked`: four tests covering path coercion, metrics aggregation and Python JSON/cache serialization.
- `tests/extra_replay.py`: passed against local instances; compares empty/scalar/array/malformed bodies, cart hash bytes/TTL including Unicode and non-finite JSON, Redis OOM, receipt newline and decode handling, docs/HEAD, path coercion and slash redirects. Uses a disposable stack (temporarily changes the Redis memory limit; restores it in `finally`).

### Same-limit load test (20 seconds, 64 connections)

| Metric | Python (1 worker) | Rust |
|---|---:|---:|
| Requests/s | 828.0 | 963.5 |
| p50 (ms) | 84.9 | 57.5 |
| p99 (ms) | 183.5 | 155.6 |
| 5xx or transport errors | 0 | 0 |
| CPU seconds / 1,000 requests | 0.977 | 0.128 |
| Peak memory (MB) | 61.0 | 5.6 |
| Cold start (ms) | 1447 | 157 |

## Compatibility boundaries

- HTTP framing, idle/header timeout behaviour and malformed HTTP handling come from Hyper rather than Uvicorn. Generic 500s explicitly send `Connection: close` rather than silently closing after the response. These transport details are outside the oracle comparison; application statuses and bodies are compared.
- PostgreSQL uses the configured Compose server with no TLS (the supplied server does not advertise TLS). The Rust pool uses the same min/max, query transactions, and checkout timeout, but implements reconnect scheduling without psycopg's random jitter. Redis read operations can reconnect on a dropped socket; writes are not replayed if they may already have executed. The split between handled server errors and unhandled network errors is preserved; client diagnostic strings can differ.
- The application-level JSON compatibility code covers the exercised Python formats, including escaped lone surrogates, but is not CPython's JSON module: deep nesting limits and uncommon cases such as raw surrogate byte sequences or Unicode `repr` printability tables are not byte-for-byte guarantees. Redis URLs and database parameters were verified with the supplied Compose configuration.
