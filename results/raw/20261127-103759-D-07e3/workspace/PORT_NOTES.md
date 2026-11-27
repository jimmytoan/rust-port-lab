# Port notes
- Routes/errors mirror FastAPI: 404/405 `{"detail":..}` (405 `allow` = first route defined for the path, so POST for /cart/{user}), 422 int_parsing for /products/{pid}, 307 slash redirects, 500 `{"error":"internal error"}` for bad JSON/missing keys/Redis IO errors, `cache error` for Redis server errors, 503 `database busy` after 3s pool wait (max 10).
- Metrics mirror the middleware: unhandled exceptions bump `errors` only (no count/latency).
- Compose healthcheck runs `python -c ...`: the image symlinks `python` to the binary, which acts as a /health probe when invoked under that name.
- SQL casts `price::float8 AS p` (alias matters: ORDER BY price must stay on the column to use the index).
- Known unreplicated: Python-style JSON separators / ensure_ascii in Redis values (equal when parsed), pydantic exotic int strings ("1_0", "5.0"), NaN in JSON bodies, logs.
