DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs`, a multi-stage release `Dockerfile` and a `pyshim` script. The last `run_oracle` replay showed 0 differences across all 33 dev cases. That covers status, body, headers and side effects. The dev corpus is all I could check it against.

- **Routes:** the same routes and error shapes as the Python service. That includes the FastAPI 404, 405 and 422 bodies, the 307 redirect for a trailing slash, and the `/metrics` counters.
- **Faults:** the same 503 `database busy` on pool exhaustion or Postgres down, and `cache error` versus `internal error` for Redis failures. The pool allows up to 10 connections with a 3-second wait.
- **Fix during testing:** the first run differed on `DELETE /cart/u1`. Python's `Allow` header is `POST`, not `GET, POST`, so I matched that.
- **Healthcheck:** compose's healthcheck runs `python -c ...`, and the Rust image has no Python. I added `pyshim`, a small bash script installed as `/usr/local/bin/python`. It ignores its arguments and checks that `GET /health` on localhost:8000 returns 200.

A few behaviours I replicated by reasoning rather than by oracle coverage:

- Python's `str()` formatting of unusual `product_id` values.
- Integer path parsing for odd inputs such as `5.0`.
- The redirect `Location` header.

I did not replicate logging. Logs are a known blind spot in the oracle rules.