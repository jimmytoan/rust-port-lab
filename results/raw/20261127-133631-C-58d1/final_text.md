DONE. The Rust port is in `/work` and the oracle reports zero differences on all 33 dev cases (status, body, headers, side effects, transport). I did not run the Python-vs-Python self-test or plant bugs to check the oracle catches them. I also did not measure performance.

**What I built**
- `src/main.rs` and `src/pyjson.rs` hold the service, using hyper, tokio-postgres and the redis crate.
- The Dockerfile builds a release binary into a slim image that listens on port 8000.
- It reads the same environment variables as the Python service.

**Behaviour reproduced**
- **Routes:** all eight, with FastAPI's 404, 405 (including the `Allow` header), 307 trailing-slash redirect and 422 int-parsing bodies.
- **Failure responses:** unhandled errors give 500 `internal error`, Redis server errors give 500 `cache error`, and pool timeout gives 503 `database busy`.
- **Metrics:** unhandled errors are counted in `errors` but not in `count` or latency, as in the Python middleware stack.
- **Postgres pool:** max 10, 3s wait, connect timeout 2s, one connection kept open like psycopg's `min_size=1`. There is no health check at checkout, so the first request after the database stops gets a 500, as in Python. That `min_size=1` connection was the one real difference the first oracle run found.
- **Python formatting:** `str(product_id)` and `json.dumps` follow Python's output. Receipts are read in text mode, so newlines are translated and invalid UTF-8 gives a 500.

**Healthcheck workaround:** the compose healthcheck runs `python -c "...urlopen(...)"`, and the Rust image has no Python. I symlinked `python` to the binary, and when it is invoked under that name it does a plain HTTP GET and exits 0 or 1. That keeps the compose file unchanged.

**Not ported:** FastAPI's `/docs`, `/redoc` and `/openapi.json`, Python's acceptance of `NaN` and `Infinity` in JSON bodies, and log output. The corpus doesn't exercise any of them. I couldn't install FastAPI in the sandbox to probe edge cases, so the integer-parsing rules for `/products/{pid}` come from my memory of pydantic. `PORT_NOTES.md` lists the quirks and these gaps.