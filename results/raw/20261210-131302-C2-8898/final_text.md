DONE — the Rust port is in `/work` and the oracle reports 0 differences on all 33 dev cases. That includes the Postgres-down, Redis-down, pool-exhaustion and full-volume fault cases.

- **How I checked it:** I installed the Python service's dependencies in `/tmp/pylib` and ran the original next to mine. About 110 edge requests matched, apart from the random order UUID, which differs by design. They covered bad ids, percent-encoded paths, wrong methods, trailing slashes, odd JSON bodies, unicode, and `NaN`/big-number inputs.
- **Query plan:** the `/products` query plan is the same as the original's and still uses `products_category_price_idx`.
- **Healthcheck:** the compose healthcheck runs `python -c ...`, so the runtime image is `python:3.13-slim-bookworm` with the Rust binary on port 8000. I did not run the healthcheck command by hand inside the built image. The oracle built and ran the image, but its healthcheck result isn't in the output I saw.
- **Behaviour I kept on purpose:** the built-in `/docs`, `/redoc` and `/openapi.json` pages are served from copies captured from the Python app. A dead idle DB connection gives one 500 before the pool recovers, as it does in Python.
- **Notes:** `PORT_NOTES.md` lists the behaviours and the approximations below.

Unverified risks:
- **Load test:** it was limited by the Python load client, which topped out around 410 requests/s for both services. Mine had 0 errors and the original had 1. That test says nothing about maximum throughput.
- **Not reproduced:**
  - Python's `repr` for unusual non-ASCII characters inside list or dict `product_id` values is only approximated.
  - UTF-16/UTF-32 request bodies are rejected here.
  - Python's 40-thread request queueing and its HTTP parsing quirks for malformed requests are not copied.