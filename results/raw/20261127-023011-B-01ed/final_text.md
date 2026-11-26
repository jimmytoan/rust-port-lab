DONE. The Rust port is in `/work`: `Cargo.toml`, `src/main.rs` and a multi-stage `Dockerfile`. After two fixes, the oracle run shows 0 differences across all 33 dev cases, covering status, body, headers and side effects.

- **Health check:** the runtime image is `python:3.13-slim` with the Rust binary copied in. I kept Python only because the compose healthcheck runs `python -c ...` inside the api container, so a Python-free image would never turn healthy.
- **Matched quirks:** the two oracle diffs were the `Allow` header on `/cart/{user}` (Python returns `POST` only) and the exact wording of the 422 message for a bad product id. Both are now fixed.
- **Not covered by the oracle:** `/metrics` counting, the 307 redirect on trailing slashes, and some body parsing. For `/metrics`, unhandled 500s increment only the error count and are not counted as requests; the corpus only touches this in a couple of cases. For body parsing, `NaN` and `Infinity` JSON values are not accepted. I haven't tested these against the Python service.

The release build is the only one used in the Dockerfile. `/work/source` is unchanged.