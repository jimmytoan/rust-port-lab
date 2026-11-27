DONE. The Rust port is in `/work` (`src/main.rs` and the Dockerfile). The oracle shows 0 differences across all 33 cases. That covers Redis down, Postgres down, pool exhaustion, the full receipts volume and bad input.

Load test against the Python service (same limits, 64 connections):

| | Python | Rust |
|---|---|---|
| req/s | 899.7 | 950.6 |
| p50 latency | 78.1 ms | 58.5 ms |
| p99 latency | 164.7 ms | 161.8 ms |
| 5xx or transport errors | 0 | 0 |
| CPU s per 1k requests | 0.685 | 0.135 |
| peak memory | 63.2 MB | 5.7 MB |
| cold start | 3,580 ms | 180 ms |

My first build had 166 errors and 31 req/s under load. The cause was casting `id::int8` and `price::text` in the SQL, which makes Postgres pick a slow plan (about 55 ms a query). The Rust code now reads `price` natively as a Postgres numeric value and the SQL is unchanged from the Python version.

- **Healthcheck:** the compose healthcheck runs `python -c ...`, and the Rust image has no Python. The image therefore has a `python` symlink to the service binary. When started under that name, it only checks `/health` on port 8000 and exits 0 or 1. The compose file needs no change.
- **Not reproduced:** a few rare inputs differ from Python. `NaN` and `Infinity` in JSON bodies are not accepted, and integers above u64 in bodies are not kept exactly. Non-UTF-8 Redis hash keys are also not handled. The corpus doesn't exercise any of these.
- **Not tested here:** I couldn't run the Python service locally, so the 422 error body for a bad product id comes from my knowledge of FastAPI, not a captured response. The oracle's bad-id case still matches.

Behaviour notes are in `/work/PORT_NOTES.md`.