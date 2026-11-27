DONE. The Rust port is in `/work` and the oracle now reports 0 differences across all 33 dev cases (status, body, headers, side effects, transport). That includes the fault cases: Redis down, Postgres down, pool exhaustion and a full receipts volume.

- **Differences found and fixed:** two showed up on the first run.
  - `Allow` on a wrong-method `/cart/{user}` request is `POST`, not `GET, POST`, because FastAPI has two routes on that path and the first one wins.
  - After Postgres stops, the first `/products` request returns 500 from a stale connection. The Python pool keeps one connection open from startup, so the port now does the same.
- **Python runtime in the image:** the final image is based on `python:3.13-slim`. The compose healthcheck runs `python -c ...` inside the api container, so `python` has to exist there.
- **Not covered by the corpus, and not ported:** FastAPI's `/docs`, `/redoc` and `/openapi.json`, HEAD handling, and Python-only JSON extensions such as `NaN`.
- **Unchecked guess:** pydantic's exact int parsing for `/products/{pid}` (for example `5.0`). Pydantic isn't installed here, so I couldn't check it against the real library.

These gaps are listed in `/work/PORT_NOTES.md`. I did not run performance measurements.