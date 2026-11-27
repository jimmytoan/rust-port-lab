DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and a multi-stage `Dockerfile` that builds with `--release`. The oracle shows 0 differences across all 33 dev cases, including the Redis-down, Postgres-down, pool-exhaustion and full-volume cases.

Load test against the Python service at the same limits:

| | Python | Rust |
|---|---|---|
| req/s | 899.7 | 935.9 |
| p50 ms | 78.1 | 67.1 |
| p99 ms | 164.7 | 184.8 |
| 5xx or transport errors | 0 | 0 |
| CPU s per 1k requests | 0.685 | 0.162 |
| Peak memory MB | 63.2 | 5.7 |
| Cold start ms | 3580 | 236 |

Throughput is about the same because Postgres, not the service, is the bottleneck. The gains are in CPU, memory and startup. p99 is slightly worse than Python's in this run.

- **Healthcheck:** the compose healthcheck runs `python -c ...`, and the image has no Python. I symlinked `python` to the Rust binary. When started under that name it does a `GET /health` and exits 0 or 1, so the compose file needs no change.
- **Price cast:** the query casts `price::float8`, which must keep an alias. Without it, `ORDER BY price` sorts on the cast column instead of using the index. My first build did that and fell to 32 req/s with 186 5xx.
- **Not replicated:** a few things aren't copied exactly, and `PORT_NOTES.md` lists them:
  - Python's JSON spacing and ASCII escaping in the Redis values. They are equal once parsed, which is how the oracle compares them.
  - Unusual integer strings in `/products/{pid}`, such as `1_0` and `5.0`. I couldn't check how pydantic treats them.
  - NaN in JSON bodies.
  - Log output.

I didn't add corpus cases beyond the 33 dev ones.