DONE: the Rust port is in `/work` (`Cargo.toml`, `src/main.rs`, `Dockerfile`, `PORT_NOTES.md`). On the final `run_oracle` run, all 33 dev-corpus cases matched the Python service, with no differences in status, body, headers or side effects. That corpus includes the Redis-down, Postgres-down, pool-exhaustion and full-receipts-volume cases. I didn't run a load comparison.

The first oracle run showed two differences, both fixed:
- **405 `Allow` header:** FastAPI answers a wrong method on `/cart/{user}` with `Allow: POST`, because the POST route is registered first. The port does the same.
- **Postgres down:** the Python service's one prewarmed connection fails on its first use, giving a 500, and requests after that get 503 "database busy". The port now prewarms a connection at startup and discards one that fails.

- **Python in the image:** the final image includes `python3` and a `python` symlink only because the compose healthcheck for `api` runs `python -c "...urlopen(...)"`. Without it the healthcheck would fail, and I can't change `compose.yaml`.
- **Not ported:** FastAPI's built-in `/docs`, `/redoc` and `/openapi.json` pages. The corpus doesn't exercise them, and `PORT_NOTES.md` records the omission.
- **Not checked against Python:** I couldn't run the Python service locally (no pip), so some edge cases rest on my reading of FastAPI and Starlette rather than on the oracle. These are:
  - path-to-int parsing (e.g. `5.0`)
  - trailing-slash redirects (307)
  - how non-string `product_id` values are turned into cart keys

`PORT_NOTES.md` also lists the other quirks I kept, such as `\r\n` becoming `\n` when receipts are read and unhandled errors counting only toward `errors` in `/metrics`.