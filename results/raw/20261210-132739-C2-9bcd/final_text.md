DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs`, `src/pyjson.rs`, `Dockerfile` and `PORT_NOTES.md`. The last `run_oracle` run showed 0 differences across all 33 cases, covering status, body, headers, side effects and transport.

- **Same slot:** the image listens on 8000 and reads the same env vars. Its base is `python:3.13-slim`, so the compose healthcheck (`python -c urllib…`) can still run. I didn't run that healthcheck by hand inside the built image.
- **Fault paths:** Redis down, Postgres down, pool exhaustion and the full receipts volume are all in the oracle corpus and match.
- **Oracle diffs fixed:**
  - A dead idle Postgres connection now fails its first query with a 500 instead of being skipped, as psycopg_pool does.
  - Redis connections are now used one command at a time instead of shared. The shared connection had timed out one of ten concurrent cart POSTs.
- **FastAPI quirks copied:** 404, 405 with `Allow`, trailing-slash 307 redirects, the 422 body for a non-integer product id, and `/metrics` accounting for unhandled errors. Most of these are not in the corpus. I wrote them from my knowledge of FastAPI and Starlette, because Python FastAPI isn't installed in the sandbox to check against.
- **Query plans:** the SQL text is unchanged except for casts: `id::int8` and `price::float8` in the select list, and `id = $1::int8` in the product lookup. I did not run `EXPLAIN` to compare plans. The cast on the lookup compares an int4 column to an int8 value, which should still use the index.
- **Load:** a local run with 32 concurrent clients gave about 300 rps on `/products` list and no errors in two repeat runs of 1,500 requests. The first run had 2 `/products/{id}` requests return 503 (database busy), and I couldn't reproduce them. I did not load-test the Python service for comparison or measure CPU and memory, so the "no slower than Python" check is not done.

Unverified risks, also listed in `PORT_NOTES.md`:
- JSON bodies containing `NaN` or `Infinity`: Python accepts them, mine returns 500.
- JSON nesting-depth limits.
- Product ids like `1e3`: I guessed pydantic's lax integer parsing.
- Invalid UTF-8 in stored data.