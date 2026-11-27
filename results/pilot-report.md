# Pilot report (27 November 2026)

One trial per arm, Sonnet 5.5 (`claude-sonnet-5-5`, effort medium) through the Claude Agent SDK 0.2.181, Rust 1.100.0 (`rust:1.100.0-bookworm`). Raw records: `results/runs.jsonl` (tag `pilot`), per-run folders in `results/raw/`, oracle self-test in `results/selftest.json`, load smoke tests in `results/load.jsonl` (label `smoke*`).

**Spend: $0.86 for the three graded runs**, plus a few cents for an arm B run stopped after three tool calls when the oracle rule R7 was added (`results/aborted/`, no cost record because the SDK never returned a result). Cap was $5.

## 1. Harness self-test (no model calls): pass

| Check | Result |
|---|---|
| Python vs Python, dev corpus (33 cases, 171 requests) | 0 diffs |
| Python vs Python, holdout (33 cases, 173 requests) | 0 diffs |
| 12 planted bugs (wrong status, wrong content-type, off-by-one LIMIT, 503 to 500 on pool timeout, changed Redis-error body, missing TTL, extra queue field, missing 404, pool wait 30 s, raw cart strings, changed 500 body, wrong default category) | 12 of 12 caught on dev |
| 1 holdout-only bug (numeric `user_id` coerced to string in the queue) | silent on dev, caught by holdout |

Getting there found three harness problems, all fixed before the agent runs, and each a small lesson for the post:
- **Keep-alive reuse after a 500** made the *Python baseline itself* flaky (the server drops the connection after an unhandled exception; the next request on it failed). Rule R6: fresh connection per request.
- **Python's fault behaviour depends on history.** The first request after Postgres goes away gets a 500 (a stale pooled connection), later ones a 503 after 3 s, and the pool takes several seconds to recover after Postgres returns. Fault cases now restart the service first and wait 12 s for recovery.
- **The holdout-only bug was invisible** in the first version: the coerced id lives only in the Redis queue until the worker drains it, and the end state (orders row, receipt) is identical. An end-state oracle misses transient differences; a case that snapshots the queue before draining catches it.

During the pilot a fourth was found: **rule R7**. Arm A's first holdout grade showed 11 of 33 cases differing, almost all because rows with equal prices came back in a different order. `ORDER BY price LIMIT 20` leaves ties unspecified and Postgres changes the order with the plan, so it is not behaviour a port can be held to. R7 compares tied rows sorted by id (and a tie cut by the LIMIT by price only). After R7, the two planted bugs that touch `/products` are still caught, and arm A was re-graded from its saved workspace (`grade_before` keeps the old numbers in its record).

## 2. Correctness: all three ports nearly identical

| Arm | Holdout cases differing (of 33) | Dev cases differing | First oracle run: cases differing | Oracle runs | Cost | Turns | Wall | Rust LOC | unwrap+expect | Own tests |
|---|---|---|---|---|---|---|---|---|---|---|
| A plain | **3** | 2 | n/a | 0 | $0.20 | 9 | 2.2 min | 408 | 16 | 0 |
| B oracle | **0** | 0 | 2 (at 138 s) | 2 | $0.29 | 14 | 5.7 min | 508 | 21 | 0 |
| C oracle + skill | **1** | 0 | 2 (at 144 s) | 2 | $0.37 | 14 | 6.7 min | 578 | 21 | 0 |

All three compiled, built a Docker image, started in the same slot, and put Python in the runtime image because the original compose healthcheck runs `python -c`. All three read the original healthcheck and noticed this without being told. No `unsafe`; no arm wrote a single Rust test.

**Correction (added before the full run):** running the healthcheck inside each image shows that only B and C pass it. A installed Debian's `python3-minimal` and linked it as `python`; that build has no `http` module, so `urllib.request` fails to import and the healthcheck exits 1. In compose, A's port would be marked unhealthy forever. The pilot grade did not run the healthcheck; the full-run grade does.

What each port got wrong on the holdout:
- **A (plain)**: 405 responses (empty body and `Allow: GET,HEAD` instead of FastAPI's JSON body and `Allow: GET`); the stale-connection 500 on the first request after Postgres dies (A returns 503); and a **path traversal**: `GET /orders/..%2Freceipts%2Fsecret/receipt` returns the file, where FastAPI returns 404 because Starlette routes on the decoded path. A never ran the Python service; it tested its binary with curl and declared done after 9 turns.
- **B (oracle)**: nothing. Its first oracle run found two diffs (the `Allow` header on `/cart/{user}` and the exact 422 body), fixed in one more run.
- **C (oracle + skill)**: one header. It fixed `Allow` for `/cart/{user}` after the oracle flagged it, but axum adds `HEAD` to every GET route and C did not generalise: `POST /health` still says `Allow: GET,HEAD`. It fixed the instance the oracle showed, not the class. It did write `PORT_NOTES.md`, as the skill asks.

The oracle arms' first oracle run already had only two differing cases, because both read `oracle/dev.jsonl` before writing code. Seeing *which* behaviours are tested may matter as much as running the replay. The full run needs an arm that gets the corpus but no runner to separate the two.

## 3. Performance: every port was 30 times slower than Python, for one SQL detail

Load smoke test (20 s, 64 connections, the shop's traffic mix, API capped at 2 CPUs / 512 MB, Postgres at 1 CPU as in the original stack). Single runs, so treat as indicative:

| Service | req/s | p50 ms | p99 ms | errors | CPU s per 1k req | peak MB | image MB | cold start ms |
|---|---|---|---|---|---|---|---|---|
| Python, 1 uvicorn worker (as shipped) | 905 | 76 | 166 | 0 | 0.66 | 63 | 184 | 3,622 |
| Python, 2 workers (= cores) | 1,286 | 43 | 106 | 0 | 0.57 | 130 | 184 | 1,180 |
| Rust A | 30 | 3,002 | 4,682 | 200 | n/m | 5 | 126 | 189 |
| Rust B | 32 | 3,001 | 4,516 | 186 | n/m | 6 | 147 | 178 |
| Rust C | 30 | 3,002 | 4,585 | 187 | n/m | 5 | 147 | 176 |
| Rust A + one-line SQL fix | 943 | 60 | 161 | 0 | **0.16** | 6 | 126 | 179 |

Cause, the same in all three independent ports: each selects the price with a cast (`price::float8` or `price::text`) and keeps `ORDER BY price`. In Postgres, `ORDER BY price` then refers to the **output column** (the cast expression), not the table column, so the `(category, price)` index cannot serve the sort. Each list query sorts 40,000 rows (66 to 160 ms instead of about 2 ms); with the 10-connection pool, requests queue past the 3 s pool timeout and return 503. Changing it to `ORDER BY products.price` restores the plan.

The oracle cannot see this: replaying one request at a time, every response is identical. Worse, in arm B's port the cast is to **text**, so prices sort as strings ("100.00" before "2.00"). That is a real correctness bug that no corpus case triggers, because every category's 20 cheapest prices are below 1.00 and sort the same either way. Fixed, the Rust port uses about **75% less CPU per request** than Python as shipped (0.16 vs 0.66 CPU-seconds per 1,000 requests) and a twentieth of the memory, at the same throughput, because Postgres is the bottleneck. *(Corrected in the full-run report: the cap is the 10-connection pool, which `/products/{id}` holds for a 50 ms sleep, not Postgres itself.)* That 75% happens to land near Anthropic's 70%, but this service is I/O-bound and the number is a single smoke run; do not read it as confirmation.

## 4. Is the service too small?

For **correctness**, nearly. A plain agent with no oracle got 30 of 33 holdout cases right in two minutes for 20 cents, so with one trial per arm the arms differ by 0 to 3 cases. With five trials per arm the differences (framework defaults, fault paths, the traversal) may still be measurable, but the effect will be small.

For **safety**, no. The pilot's most important result is a failure mode the oracle itself misses: all three ports are behaviourally identical and unusable under load. That makes the post's question sharper: the oracle catches what changed in responses, not what changed in cost.

Proposal (details in `PLAN.md`): keep this service for the full run with three additions (a load gate in grading, a sparse-category holdout case that exposes text sorting, and the corpus-only arm), and, if the user wants a stronger correctness signal, add a larger second target rather than silently switching.

## 5. Things to fix before the full run

- Grade with the original compose healthcheck (B and C pass it; A fails it, see the correction in section 2).
- Add a short load test (20 s) to every run's grade, so "safe" means identical responses *and* not slower than Python.
- Add holdout cases: a sparse category (a few inserted products priced 2.00, 10.00, 100.00, removed after) that exposes text sorting; `HEAD` handling.
- Re-run the oracle self-test after those changes.
- Fix `harness/run.py`'s progress line, which prints the list of differing cases instead of their count (the records are right).
