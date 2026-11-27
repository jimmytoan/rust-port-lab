DONE. The Rust port is in `/work`, and the oracle shows zero differences. All 33 corpus cases matched on status, body, headers, side effects and transport, including the Redis-down, Postgres-down, pool-exhaustion and full-receipts-volume cases. I didn't run any load or performance comparison.

- **Layout:** `Cargo.toml`, `src/main.rs`, a multi-stage `Dockerfile` with a release build only, and `PORT_NOTES.md`.
- **Python in the image:** the runtime image is `python:3.13-slim-bookworm` with the Rust binary copied in. The compose healthcheck runs `python -c ...` inside the api container, and I couldn't change the compose file. An image without Python would never turn healthy, so the proxy would never start.
- **Quirks kept:**
  - **Routing:** 404 and 405 bodies match, and the `Allow` header on a wrong-method request to `/cart/x` is `POST`, as in the Python service. A trailing slash returns a 307 redirect.
  - **Validation and errors:** non-numeric `/products/{pid}` returns a 422 with FastAPI's body shape. Bad JSON or a missing field returns a 500 `internal error`. A Redis response error such as `WRONGTYPE` returns a 500 `cache error`.
  - **Pool and metrics:** the DB pool uses the same size, 3s wait and 2s connect timeout, and a wait timeout returns a 503 `database busy`. `/metrics` keeps the same counting rules.
- **Known gaps:** a few edge cases aren't covered by the corpus and aren't ported:
  - JSON `NaN`/`Infinity` literals and a byte-order mark in request bodies.
  - Python-exact `json.dumps` formatting of the values stored in Redis. The stored values parse to the same JSON.
  - The log format.

  These are listed in `PORT_NOTES.md`.

I didn't touch `/work/source`.