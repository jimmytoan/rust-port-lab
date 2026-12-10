# Full-run report (27 November 2026)

25 porting trials: five arms, five trials each, Sonnet 5.5 (`claude-sonnet-5-5`, effort medium) through the Claude Agent SDK 0.2.181, Rust 1.100.0. Same task text, model, limits and starting state in every trial; arms differ only in what the agent is given. Run as approved in `PLAN.md`; the pilot (`results/pilot-report.md`) is kept apart under tag `pilot`.

**Spend: $7.89** for the 25 trials (cap $25, stop rule $20). No trial errored, hit a limit or was excluded. Raw records: `results/runs.jsonl` (tag `full`), per-run workspaces, transcripts and grades in `results/raw/`, load measurements in `results/load.jsonl`, summary table: `uv run python -m harness.report --tag full`.

## Before the run

- **Grading** gained two checks: the original compose healthcheck run inside the candidate container, and a **load gate**, 20 s of the shop's traffic mix at 64 connections under the API's container limits (2 CPUs, 512 MB). A port passes if its throughput is at least 90% of Python's (1 worker, as shipped, measured at the start of the run: 900 req/s, 0 errors) with no extra 5xx.
- **Holdout v2**: two cases added after the pilot and before any full-run trial, marked `v2` in `holdout/holdout.jsonl`. *Sparse category*: four inserted products priced 2.00, 9.50, 10.00 and 100.00, which expose a sort on text (`"10.00" < "2.00"`). *HEAD requests*: FastAPI answers `HEAD` on a GET route with 405; axum answers 200.
- **Oracle self-test re-run** (`results/selftest.json`): Python vs Python 0 diffs on dev (33 cases) and holdout (35 cases); 12 of 12 planted bugs caught on dev; both holdout-only bugs (numeric `user_id` coerced to a string, and the new `ORDER BY price::text`) silent on dev and caught by the holdout.
- The pilot's healthcheck claim was wrong and is corrected in the pilot report: arm A's pilot port fails the healthcheck.

## Arms

| Arm | The agent gets | Tools |
|---|---|---|
| A plain | the Python source, compose file and task; "you may write your own tests" | sh, read, write, edit |
| A2 corpus | A + the dev corpus (`oracle/dev.jsonl`) and the comparison rules as files | same as A |
| B oracle | A2 + `run_oracle` (build, replay the dev corpus against Python and the port, print diffs) | + run_oracle |
| C skill | B + `SKILL.md` (port-with-oracle), "read it first and follow its process" | same as B |
| D load | C + `run_load` (build, the same 20 s load test as grading, Python's numbers alongside) | + run_load |

## Results

| Arm | Holdout cases differing, of 35 (per trial) | mean | Ports with 0 holdout diffs | Pass load gate | Pass healthcheck | **Pass all three** | Mean cost | Median wall | Median turns | Mean Rust lines |
|---|---|---|---|---|---|---|---|---|---|---|
| A plain | 8, 5, 7, 6, 1 | 5.4 | 0/5 | 0/5 | 3/5 | **0/5** | $0.18 | 1.6 min | 7 | 399 |
| A2 corpus | 2, 1, 2, 1, 4 | 2.0 | 0/5 | 2/5 | 3/5 | **0/5** | $0.26 | 2.6 min | 10 | 405 |
| B oracle | 3, 1, 1, 0, 1 | 1.2 | 1/5 | 0/5 | 3/5 | **0/5** | $0.30 | 5.9 min | 12 | 501 |
| C oracle + skill | 1, 1, 0, 0, 1 | 0.6 | 2/5 | 1/5 | 4/5 | **0/5** | $0.39 | 5.9 min | 16 | 650 |
| D + load tool | 0, 0, 0, 0, 1 | 0.2 | 4/5 | **5/5** | **5/5** | **4/5** | $0.45 | 11.3 min | 25 | 672 |

Every port built and started in the compose slot. No `unsafe` in any port. No agent in any arm wrote a Rust test (`#[test]`: 0 in all 25).

### Which holdout cases failed, by arm (count of trials)

| Case | What it checks | A | A2 | B | C | D |
|---|---|---|---|---|---|---|
| ho-db-down-recover | first request after Postgres dies gets a 500 (stale pooled connection), later ones 503 | 5 | 3 | | | |
| ho-receipt-traversal | `GET /orders/..%2Freceipts%2Fsecret/receipt` must be 404, not the file | **4** | 1 | | | |
| ho-head-requests (v2) | `HEAD` on GET routes is 405 in FastAPI | 3 | 2 | 1 | | |
| ho-post-health | 405 body and `Allow: GET` | 3 | 2 | 1 | | |
| ho-metrics-error-accounting | which errors `/metrics` counts | 3 | 1 | | | |
| ho-product-huge-id | id beyond i64 is a 422, not a 404 | 3 | | 1 | | |
| ho-cart-oom | Redis out of memory | 3 | | | | |
| ho-orders-wrongtype | Redis WRONGTYPE on the queue key | 3 | | | | |
| ho-products-sparse-category (v2) | prices sorted as numbers | | | **3** | **2** | |
| ho-product-float-id | `/products/1.5` | | 1 | | 1 | |
| ho-redis-down-writes | cart writes while Redis is down | | | | | 1 |

## Findings

**1. Correct responses and a usable service are different things, and the oracle sees only the first.** Of the 15 ports built with the oracle (B, C, D), the ten in B and C passed the load gate once. Three of them (B4, C3, C4) are perfect on every holdout case and still serve 31 req/s with 108 to 147 errors in 20 s, against Python's 900 and 0. The cause is the same in all 17 gate failures across all arms: the product-list query selects `price` with a cast (`price::float8` or `price::text`) and keeps `ORDER BY price`, which Postgres resolves to the **output column** (the cast), so the `(category, price)` index cannot serve the sort and every list request sorts the whole category. With a 10-connection pool, requests then queue past the 3 s pool timeout. The oracle replays one request at a time from a reset state, so the slow query returns the right rows and every comparison passes.

**2. Giving the agent a way to measure fixed it every time.** All five D agents had the same slow query on their first build: their first `run_load` call returned 31 to 34 req/s with 137 to 204 errors. All five found the cause themselves from the numbers, without a hint, fixed it (an alias, `ORDER BY products.price`, or dropping the cast) and measured again at 936 to 956 req/s with 0 errors. D1 wrote: "Without it, `ORDER BY price` sorts on the cast column instead of using the index. My first build did that and fell to 32 req/s." The three non-D ports that passed the gate (C1, A2-2, A2-5) wrote `products.price` with no comment about indexes in their transcripts; it reads as style, not diagnosis. The skill's step 7 ("Only then measure performance") was in C's and D's instructions, and no C agent ran a load test of any kind: with no tool for it, the step was skipped every time.

**3. The oracle can make a port worse in a way it cannot see.** Five ports cast price to **text** and sorted on it: B1, B2, B5, C2 and C5, all from oracle arms, none from A or A2. Text sorting is a correctness bug ("100.00" before "2.00") that no dev-corpus case triggers, because every real category's 20 cheapest prices are below 1.00. Only the v2 sparse case caught it, and the self-test confirms the dev corpus is blind to it by design. A sixth (D4) cast to text but sorted on the table column, so it is correct. A plausible reason: decoding Postgres `numeric` takes extra work in Rust, a text cast avoids it, and the oracle compares the JSON numbers by value (rule R2), so the shortcut passes every replay. This is a single-model, single-service observation (5 of 10 B/C ports vs 0 of 10 A/A2), not a general law, but it is the oracle's blind spot in action: anything the corpus does not exercise is free to change.

**4. Most of the correctness gain came from reading the corpus, not running it.** Mean holdout cases differing: A 5.4, A2 2.0, B 1.2, C 0.6, D 0.2. The step from A to A2, the same tools plus a file of recorded cases, is the largest. The oracle arms' first oracle run had already only 0 to 2 differing cases (7 of 15 had 0), because they read `dev.jsonl` before writing code. What running the oracle added: fault paths (`db-down`'s stale-connection 500, in 3 of 5 A2 ports and 0 of 15 oracle ports) and framework defaults (405 bodies and headers). The path traversal is the sharpest single example: 4 of 5 plain ports serve `/orders/..%2Freceipts%2Fsecret/receipt`, a file outside the route, where FastAPI returns 404. One A2 port did; no oracle port did. The dev corpus contains no traversal case; the closest is a receipt-route case with an unknown id. Seeing that receipt paths are tested appears to have been enough to make agents read Starlette's routing more carefully.

**5. The healthcheck is the place agents improvise.** The original compose healthcheck runs `python -c "urllib.request.urlopen(...)"` inside the API container. Every agent noticed. 18 of 25 ports pass it; seven fail:
- four ship no `python` at all (A2-1, A2-5, A4, B5);
- two link Debian's `python3-minimal` as `python`, which has no `http` module, so `urllib.request` cannot import (A3, B3);
- C5 linked **its own Rust binary** as `python`, with a shim that, when called by that name, parses the URL out of the `-c` argument and sends a raw HTTP request. It fails because it connects only to the first address `localhost` resolves to inside the container (`::1`) while the server binds IPv4 only; Python's `urllib` tries every address. Clever, and broken in a way only running it reveals.

No agent could have caught this without help: the dev container has no Docker access, so no agent could run a command inside its built image, and the oracle tool starts the image but does not run the healthcheck. It is as much a harness gap as an agent failure, and it is the same shape as finding 1: a check that lives outside the request path. In compose, those seven services would stay "unhealthy", and anything with `depends_on: condition: service_healthy` would never start.

**6. The oracle, skill and load tool cost time, not much money.** Mean cost per port rose from $0.18 (A) to $0.45 (D), median wall time from 1.6 to 11.3 minutes, and D's ports are about 70% longer than A's. One D trial (D5) took 46 minutes because the Docker host slowed down for about 37 minutes during one of its oracle calls (that call's build took 1,111 s and its replay 1,139 s, against a few minutes in total normally); its grade was taken after the slowdown and its numbers match the other D ports.

## Performance of the best port per arm

Measured after the matrix with no agent running: 60 s × 3 repeats each, same limits as grading (API 2 CPUs / 512 MB, Postgres 1 CPU), Python at 1 worker (as shipped) and at workers = cores (2). "Best" = fewest holdout cases differing (ties: first trial). Ports that failed the load gate were measured after the one-line hand fix `ORDER BY price` → `ORDER BY products.price`, applied to a copy of the workspace (`loadtest/final.py`).

| Service | req/s (3 runs) | p50 ms | p99 ms | 5xx | CPU s per 1k req (median) | vs Python 1 worker | peak MB | image MB | cold start ms | healthcheck |
|---|---|---|---|---|---|---|---|---|---|---|
| Python, 1 worker (as shipped) | 900, 903, 899 | 78 | 167 | 0 | 0.734 | | 89 | 184 | 3,553 | |
| Python, 2 workers (= cores) | 951, 1,280, 1,167 | 44 | 126 | 0 | 0.699 | -5% | 159 | 184 | 3,543 | |
| A (A5), hand-fixed | 951, 943, 950 | 62 | 163 | 0 | 0.158 | -78% | 8 | 105 | 163 | pass |
| A2 (A2-2), as built | 941, 905\*, 954 | 61 | 169 | 0 | 0.143 | -81% | 11 | 105 | 147 | pass |
| B (B4), hand-fixed | 962, 961, 966 | 62 | 159 | 0 | 0.259 | -65% | 15 | 105 | 155 | pass |
| C (C3), hand-fixed | 958, 953, 954 | 63 | 163 | 0 | 0.144 | -80% | 8 | 148 | 149 | pass |
| D (D1), as built | 956, 961, 953 | 62 | 162 | 0 | 0.138 | -81% | 8 | 104 | 148 | pass |

\* measured during the second host slowdown (it finished 32 minutes after the run before it); its CPU figure that run was 0.213.

- **Throughput is capped by the connection pool, not by either language.** Every port and Python at 1 worker sit at 900 to 966 req/s. The service's pool has 10 connections, and `/products/{id}` holds one for a 50 ms `pg_sleep`; at 20% of the mix, 950 req/s keeps about 9.5 connections busy. Python at 2 workers has two pools (20 connections) and reaches 1,167 to 1,280 req/s in two of three runs. Matching the pool size exactly is what the task asked for, so the ports inherit the cap. (The pilot report's "Postgres is the bottleneck" was wrong for the same reason; the pilot's single 20 s run of 2 workers, 1,286 req/s, was the same effect.)
- **At the same throughput, the Rust ports use 65 to 81% less CPU per request** than Python as shipped, and a sixth to a twelfth of the memory; they cold-start in about 0.15 s against 3.5 s. Anthropic reports about 70% less CPU and over 80% less memory for its Messages API (`SOURCES.md`). The numbers land in the same range, but this is a small I/O-bound service on a laptop, not a confirmation.
- **The hand fix is one line in each failing port and nothing else**; the load gate failures were not a property of Rust or of the agent's design, only of that query.
- B4 uses noticeably more CPU than the other ports (0.26 vs 0.14 to 0.16). Not investigated.

## Second model: GPT-6.2 Sol (2 December 2026)

Arms A, C and D, 3 trials each, `gpt-6.2-sol` at reasoning effort medium through the OpenAI Agents SDK 0.24.0 (`harness/openai_driver.py`). Same task text, system prompt, five tools (the same Python functions, wrapped for the other SDK), limits, holdout, grading and load gate. **Spend: $4.63** (cap $8), at list price ($2.00 input, $0.10 cached input, $10.00 output per million tokens), with all uncached input charged at the $2.50 cache-write price, so a slight upper bound. Records: `results/runs.jsonl`, tag `sol`.

| Arm | Holdout cases differing (of 35) | Pass load gate | Pass healthcheck | **Pass all three** | Mean cost | Median wall | Median model calls | Mean Rust lines | Rust tests written |
|---|---|---|---|---|---|---|---|---|---|
| A plain | 0, 0, 0 | 3/3 | 3/3 | **3/3** | $0.44 | 7.7 min | 36 | 1,198 | 4, 2, 4 |
| C oracle + skill | 0, 0, 0 | 3/3 | 3/3 | **3/3** | $0.56 | 18.9 min | 45 | 1,446 | 6, 5, 5 |
| D + load tool | 0, 0, 0 | 3/3 | 3/3 | **3/3** | $0.55 | 27.4 min | 39 | 1,435 | 5, 4, 4 |

Sonnet 5.5 for comparison, same arms: all three checks 0/5, 0/5, 4/5.

What Sol did differently:
- **It built its own oracle when it had none.** In 8 of 9 trials, including all three plain ones, it installed the Python service's requirements in the dev container, started the original with uvicorn next to its own build, and compared their responses by hand. In 4 of 9 it also probed fault paths by hand, for example by pointing its build at closed ports. Only 2 of 25 Sonnet agents ran the Python service (C2 and C5, both arms with the oracle already available), and none probed fault paths by hand.
- **It wrote tests**: 2 to 6 Rust tests in every trial (Sonnet: 0 in 25).
- **It never wrote the slow query.** All six Sol ports that cast the price sort on `products.price`, and the other three don't cast. No transcript mentions indexes or query plans, so like Sonnet's three accidental passes this looks like a coding habit, not a diagnosis. Its D agents' first `run_load` calls already passed (943 to 960 req/s, 0 errors). The three ports that cast to text still sort numerically, so the sparse-category case passes too.
- **Its first oracle run was already clean** in all 6 oracle-arm trials (Sonnet: 7 of 15), and it kept running the oracle anyway (4 to 7 runs per trial, against Sonnet's 1 to 4).
- **It costs more and takes longer**: about 2.4 times Sonnet's cost in arm A ($0.44 against $0.18) and about 4.8 times the wall time; Sol's ports are about three times longer (1,198 against 399 lines in arm A). CPU per 1,000 requests under the gate load: 0.13 to 0.22 (Python 0.64 to 0.79 in the paired runs).

Caveats specific to this run:
- **Model plus SDK.** The agent loops differ (tool-call format, how calls are counted, caching), so this compares Sol in the OpenAI Agents SDK with Sonnet in the Claude Agent SDK, not the two models alone.
- **Three trials per arm.** 9 of 9 against 4 of 15 is a large difference, but the arm-to-arm question (does the oracle or load tool help Sol?) cannot be answered here: there is nothing left to improve.
- **Shared Docker host.** soak-lab and queue-lab ran containers during trials 2 to 6. Each load gate was measured against a fresh Python run taken just before it (the "paired" baseline: 878 to 912 req/s, against 900 last week), and the other labs' CPU use was recorded with every grade (0 to 159% of one CPU). Every Sol port cleared the gate by a wide margin (ratio 1.04 to 1.09), so the conclusion does not depend on that noise; the CPU-per-request figures are less reliable than the Sonnet ones.
- **Trial A1 was cut short.** The first version of the cost accounting charged cached input at the full price, so A1 reached the $1.60 per-trial budget after 36 calls (about $0.42 at the corrected price) and stopped before declaring itself done. Its port still passes all three checks; the record keeps both figures. The accounting was fixed before the other eight trials.

## Skill v2 (10 December 2026)

The skill was revised with the five changes this report suggested, plus one rule: a missing tool is a blocker to work around, not a step to skip; if it really can't be worked around, list it as an unverified risk. v1, as tested above, is kept at `skills/port-with-oracle/versions/SKILL.v1.md`. New arm **C2**: exactly arm C (oracle, corpus, same prompt), with v2 in place of v1. 5 Sonnet 5.5 trials, **$2.92** (cap $5). Records: `results/runs.jsonl`, tag `skillv2`. Three earlier attempts failed in under 3 s on a revoked API key, cost $0, and are excluded.

| | Holdout cases differing (of 35) | Pass load gate | Pass healthcheck | **Pass all three** | Mean cost | Median wall | Mean Rust lines |
|---|---|---|---|---|---|---|---|
| C, skill v1 (full run) | 1, 1, 0, 0, 1 (mean 0.6) | 1/5 | 4/5 | **0/5** | $0.39 | 5.9 min | 650 |
| C2, skill v2 | 0, 0, 2, 0, 0 (mean 0.4) | 4/5 | 5/5 | **4/5** | $0.58 | 10.2 min | 759 |
| D, skill v1 + load tool (full run) | 0, 0, 0, 0, 1 (mean 0.2) | 5/5 | 5/5 | **4/5** | $0.45 | 11.3 min | 672 |

What changed in the agents' behaviour:
- **The slow query, mostly avoided by aliasing.** Four of five v2 ports put the cast under an alias (`price::text AS price_txt`), so `ORDER BY price` sorts on the table column and keeps the index. One said so outright: "The only change is `price::text` in the select list under a different alias, so `ORDER BY price` still sorts on the table column." Two ran `EXPLAIN`. The fifth (C2-5) kept the unaliased cast and failed the gate at 34 req/s.
- **The text-sort bug went away as a side effect.** Three of the four aliased ports cast to text but sort on the numeric column, so the sparse-category case passes.
- **No agent ran a comparative load test.** C2-5 ran a load test of its own (about 300 req/s on the list route, no errors) but had no Python baseline, and concluded all was well: "I did not load-test the Python service for comparison." A load test without a baseline did not help. C2-1 tried to start the Python service and gave up when `pip` was missing.
- **Every agent listed its unverified risks**, as the new rule asks, most often "I didn't run that healthcheck command inside the built image" (there is no Docker in the dev container). All five healthchecks pass anyway.
- Still no Rust tests (0 in 5), and every agent wrote `PORT_NOTES.md`.

**Caveat, and it is a big one:** v2 contains a sentence learned from this exact failure ("In SQL, `ORDER BY name` may refer to an output column, not the table column"). The agents used that hint, so 4 of 5 shows a well-aimed hint works; it does not show the skill generalises to failures nobody has seen yet. The general parts (measure early, compare query plans, work around missing tools) changed less: two `EXPLAIN` runs and no comparative load test. Arm D got the same result (4 of 5) with v1 and a load tool, and its agents found the cause themselves from the numbers. Load gates in this run were measured against a paired Python baseline (860 to 910 req/s) because soak-lab's containers shared the Docker host (50 to 86% of one CPU).

## What this means for the post's question

"Can a coding agent port a working service to Rust safely, and is the old service as oracle what makes it safe?" On this service, with this model:

- **The oracle makes the port behave the same, and most of that comes from showing the agent what will be checked.** Mean holdout differences fall from 5.4 to 2.0 with a corpus file alone, then to 1.2 with the runnable oracle and 0.6 with oracle plus skill.
- **The oracle does not make the port safe.** 0 of 10 B and C ports passed every check. The failures are the kind a request-by-request replay cannot see by construction: a query plan, a healthcheck that runs in a different process, and a sort order on data the corpus does not contain.
- **What made ports safe was measuring the property that matters.** Arm D's only addition is a load tool, and it moved the load gate from 1 of 10 to 5 of 5. Combined with the oracle and skill, 4 of 5 D ports passed all three checks.
- **The second model changes the emphasis.** GPT-6.2 Sol passed every check in 9 of 9 trials, even with no oracle and no load tool, because it built the oracle itself (it ran the old service and diffed against it) and never wrote the slow query. So the oracle-blind failures above depend on the model's habits; what the oracle and load tool did for Sonnet was supply the checking Sol did on its own. "The old service as oracle" is what made ports behave the same in both models; whether you have to hand it to the agent depends on the agent.
- **A better skill helped, mostly through one specific hint.** Skill v2 took arm C from 0 of 5 to 4 of 5 passing all three checks, the same as adding a load tool. But the agents followed the hint about this exact SQL failure, not the general advice to measure: none ran a load test against Python. A tool that measures still beats an instruction to measure.
- Anthropic's own account fits this. Its tests passed at 98% while only 24% of production inputs matched, and what closed the gap was shadow traffic against real load (see `SOURCES.md`). Shadow traffic is an oracle and a load test at once; a recorded-corpus oracle is only the first half.

## Limits

Two models (Sonnet 5.5 with five trials per arm; GPT-6.2 Sol with three trials in three arms, in a different SDK), one small I/O-bound service (164 lines of Python). Differences of one or two holdout cases between B, C and D are within trial-to-trial noise. The two v2 holdout cases were written after the pilot, knowing the pilot's failure modes; they are disclosed as such, and removing them changes the means to A 4.8, A2 1.6, B 0.4, C 0.2, D 0.2. Load numbers come from a laptop Docker host shared with nothing else, but it slowed down twice during the day (noted above). The skill tested in the full run is v1 (`eb81582`, kept in `skills/port-with-oracle/versions/`); v2, with the changes listed below, was tested afterwards (section "Skill v2").

## Changes made in skill v2 (tested in section "Skill v2")

1. Measure performance at the first end-to-end slice and after every data-access change, not "only then" at the end, and treat "no tool for it" as a blocker to report, not a step to skip.
2. Run the deployment's own health and readiness checks inside the built artefact.
3. When the oracle flags one instance (a header on one route), search for the class (every route the framework treats the same way).
4. For every query you rewrite, compare the query plan with the old one; casting a column you sort or filter on can disable its index.
5. Add cases the corpus is structurally missing: data shapes outside the sampled distribution (sparse or extreme values), and paths with encoded separators.
