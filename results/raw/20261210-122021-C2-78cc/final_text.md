DONE. The Rust port is in `/work` and the oracle shows zero differences across all 33 corpus cases (status, body, headers, side effects, transport). That run was after one fix, an `Allow` header difference on 405 responses for `/cart/{user}`.

- **Image:** `/work/Dockerfile` builds a release binary and runs it on `python:3.13-slim`. I kept Python in the image because the compose healthcheck runs `python -c urllib...`. I didn't run that healthcheck command inside the built image.
- **Behaviour matched:**
  - Framework responses: 404, 405 with `Allow`, 405 for HEAD, the trailing-slash 307, and the 422 body for a bad product id.
  - Failure bodies: 500 `internal error`, 500 `cache error` and 503 `database busy`.
  - Redis payloads written in Python's `json.dumps` and `str()` formats.
  - Receipt newline handling.
  - Pool limits (`DB_POOL_MAX`, `DB_POOL_TIMEOUT`) and the metrics counting quirks.
- **Queries:** the SQL is the same text as the Python version. The only change is `price::text` in the select list under a different alias, so `ORDER BY price` still sorts on the table column. I did not compare query plans.
- **Not verified:** I could not run the Python service locally (no pip in the sandbox), so I did no load comparison, only a quick smoke test of the Rust binary.
- **Known gaps:** a request body containing `NaN` or `Infinity` gets a 500 here, while Python accepts it. Some unusual integer formats in `/products/{pid}` (underscores, exponents) may parse differently from Python. Paths with invalid UTF-8 percent-encoding are untested. These are listed in `PORT_NOTES.md`.