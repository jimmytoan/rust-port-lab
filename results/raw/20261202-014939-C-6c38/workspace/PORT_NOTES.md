# Port notes

The Python service, including its framework defaults, is the specification. `source/` is unchanged.

| Behaviour | Contract |
|---|---|
| `GET /health` | 200 JSON `{"status":"ok"}` without contacting dependencies. |
| `GET /metrics` | 200 JSON, bucket by first decoded path component (empty becomes `root`); insertion order, last 500 samples, cumulative count/error count. Upper median and index `int(n*.95)-1`, milliseconds rounded to one decimal. The current request isn't counted yet. `queue` contains `orders_pending`, `orders_processing`, `orders_failed` from sequential LLENs, or only `error` with Redis exception text. This replaces any existing `queue` route bucket. |
| Handler errors and metrics | Completed responses increment count and sample; 5xx also increments errors. Unhandled exceptions increment errors only (bucket is invisible until sampled). PoolTimeout → 503 `{"error":"database busy"}`; Redis ResponseError → 500 `{"error":"cache error"}`; all other exceptions → 500 `{"error":"internal error"}`. |
| `GET /products` | Category is a string, defaults to `cat-1`, last value on duplicates, empty allowed. Query `ORDER BY price LIMIT 20` with unspecified tie order. 200 array of `{id:int,name:str,price:float}`; `[]` on no match. No writes. |
| `GET /products/{pid}` | Pydantic integer string coercion; invalid path value → 422 `detail` array with `type`, `loc`, `msg`, `input`. On valid ID, executes a 50ms `pg_sleep` before SELECT in the same transaction. 200 product adding `category:str`, or 404 `{"detail":"Not Found"}`. |
| Postgres startup and faults | Asynchronous startup at min 1 connection, max configured; growth under demand. Checkout timeout is per waiter; failed establishment is retried with backoff. A connection already handed out can fail during its query (unhandled 500); pool subsequently replaces it. No transparent query retries. |
| `POST /cart/{user}` | Parse body as JSON regardless of Content-Type. Subscript `product_id` with no other validation. HSET `cart:{user}`, field Python `str(product_id)`, value Python `json.dumps` of entire body, then separate EXPIRE (3600 seconds). 200 `{"ok":true}`. Missing key, wrong body type, malformed or empty JSON → unhandled 500. Wrong Redis type or OOM → cache error; connection failure → internal error. |
| `GET /cart/{user}` | 200 object mapping Redis hash field strings to parsed values; missing hash → `{}`. Redis ResponseError handled as cache error; invalid stored JSON, unencodable response or transport failure → internal error. Does not renew TTL. |
| `POST /orders` | Parse JSON regardless of Content-Type; require `user_id` and `items` keys only, discard extras. LPUSH `orders` with Python JSON of `{id:uuid4,user_id,items}`, no TTL. 202 `{"id":"…","status":"queued"}`. Same malformed/missing/type and Redis errors as cart. No direct DB writes or file writes. |
| `GET /orders/{oid}/receipt` | Read `{RECEIPTS_DIR}/{oid}.txt`; nonexistent → 404 `{"detail":"receipt not ready"}`. Existing → 200 `text/plain; charset=utf-8`, UTF-8/universal newlines; other read failures → internal error. Empty/partial files are served as found. A full volume affects the unchanged worker, not the order submission or API reads. |
| Unknown path | 404 JSON `{"detail":"Not Found"}`. Paths decoded before matching, nonempty single-segment params. |
| Wrong method | 405 JSON `{"detail":"Method Not Allowed"}` and `Allow` from the first partially matching route (POST for `/cart/{user}`). Application GET routes don't include HEAD; HTTP HEAD sends no body. |
| Trailing slash | 307 with empty body and absolute `Location` (including query) when the alternate path matches, even if only partially by method. |
| `GET /openapi.json`, `/docs`, `/docs/oauth2-redirect`, `/redoc` | Default FastAPI 0.115.12 docs/schema; built-in documentation routes also support HEAD. |
| Headers | JSON uses `application/json`; documentation HTML is `text/html; charset=utf-8`. Default date/server headers, content length where applicable; no CORS middleware. |
| Config | Required `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `REDIS_URL`; `DB_PORT=5432`, `DB_POOL_MAX=10`, `DB_POOL_TIMEOUT=3` seconds, connect timeout 2 seconds, `RECEIPTS_DIR=/data/receipts`, `LOG_LEVEL=INFO`. `RECEIPT_CACHE` is not read by API. Port 8000, all interfaces. Compose healthcheck invokes `python`, which must remain available in the image. |

## Corpus and oracle

The supplied recorded corpus and comparison rules are unmodified. It covers normal traffic, invalid inputs, missing records, concurrency, Redis wrong type/outage, DB outage, pool contention and full receipts volume. A temporary build of the unchanged Python API was compared old-vs-old: 33 cases, zero differences. Use local Python baseline probes for additional framework cases and documentation.
Mutation check: 61 differences reported across status, body, headers and side effects after changing cart response/status/media type and deliberately omitting TTL; temporary candidate removed.

## Verification

- Final release image: **33 oracle cases, zero differences** in status, body, headers, side effects, transport or harness. No normalisation or corpus changes.
- `cargo test --locked --offline`: five unit tests covering path validation/routing and the Redis JSON codec, including malformed, deep, and nonfinite inputs.
- `python3 tests/probe.py 18081 8000`: 31 extra old-vs-new requests matched status, exact response bytes, Content-Type, Allow, Location and Content-Length. These include default documentation routes, HEAD, slash redirects, URL decoding, malformed/empty/scalar POSTs, repeated query parameters, receipt newline conversion and invalid UTF-8 on disk.
- No production performance claims; the oracle is a compatibility/fault test, not a load benchmark.

## Parity boundaries

The image uses Hyper, tokio-postgres and the Rust Redis client rather than Uvicorn, libpq and redis-py. The recorded cases match, but low-level protocol parsing, connection scheduling/retry timing, and diagnostics can differ outside the tested cases. In particular, the SQL projection casts the result's numeric price to text for decoding and the Rust client doesn't reproduce psycopg's automatic preparation threshold; physical plans and ordering within SQL price ties can differ as noted in R7. `/metrics` emits matching queue lengths and handles Redis exceptions, but error messages from the different Redis clients aren't byte-identical for every possible connection/configuration fault. The Redis codec models the Python formats used by the service; exact Python recursion limits, Python `repr` for all Unicode categories, and rare float formatting ties are not guaranteed. Documentation assets were captured verbatim from the framework defaults. Python is installed in the runtime image only to preserve the existing Compose healthcheck command; all request handling is Rust.
