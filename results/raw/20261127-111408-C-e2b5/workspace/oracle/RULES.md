# Oracle normalisation rules

Everything not listed here is compared exactly. Code: `oracle/normalise.py` and `oracle/replay.py`.

| Rule | What is ignored | Why |
|---|---|---|
| R1 | Values matching a UUID pattern are replaced with `<uuid>` everywhere (bodies, Redis values, order rows, receipt file names and text). The number of distinct UUIDs per case is still compared. | Order ids are `uuid4()`: random by design. The count catches "same id twice" or "id not propagated". |
| R2 | JSON is compared after parsing: object key order is ignored, numbers compare by value (`12 == 12.0`). Array order **is** compared. | Key order and `12` vs `12.0` are not visible to a JSON client. |
| R3 | Only two response headers are compared: `content-type` (lower-cased, spaces removed) and `allow` (as a sorted set). Others (`date`, `server`, `content-length`, `connection`, header order) are ignored. | Those vary by server library and are not part of this API's contract. `content-length` follows from the body, which is compared. |
| R4 | In `/metrics`, `p50_ms`/`p95_ms` become "number or null", and `queue.error` text becomes `<str>`. Counts and error counts are compared exactly. | Latency is timing; the error text comes from the Redis client library. |
| R5 | Requests sent concurrently are compared as a multiset of (status, headers, body); Redis list order is not compared in cases marked `unordered`. | Completion order of parallel requests is scheduling. |
| R6 | Every request uses a fresh TCP connection (no keep-alive). | Whether a server closes a connection after an error is a server-library detail, and reusing one made the Python baseline itself flaky. |
| R7 | In `/products` lists, rows with equal `price` are compared sorted by id, and on a full page (20 rows) rows tied with the last price are compared by price only. Prices, their order, page length and all other rows are compared exactly. | The query is `ORDER BY price LIMIT 20`: SQL does not define the order of ties, and Postgres changes it with the plan (prepared statements switch from custom to generic plans after a few executions). Added after the pilot's arm A, whose port used the same SQL and still ordered ties differently. |

State: every case starts from a reset (Redis flushed and `maxmemory` restored, `orders` truncated, receipts volume emptied, faults undone). Cases marked `fresh_target` also restart the service so in-process counters and pools start from zero. Products are static (2,000,000 rows) and shared.

Side effects compared after each case: all Redis keys (type, value with JSON parsed, whether a TTL is set), all rows of `orders` (after the unchanged Python worker drains the queue, in cases that call `drain`), and every receipt file (name and content).

Known blind spots, on purpose: absolute latency and the p95 arithmetic in `/metrics` (R4 hides both); log output; behaviour under keep-alive (R6); anything the corpus does not exercise.
