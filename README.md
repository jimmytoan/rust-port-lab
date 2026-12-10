# rust-port-lab

Can a coding agent port a working service to Rust safely, and is the "old service as oracle" what makes it safe?

**Write-up:** [I Had AI Agents Port a Python Service to Rust 39 Times. The Old Service as Oracle Made Them Correct, Not Safe](https://jimmytoan.com/technology/ai-agents-port-python-to-rust-oracle). Every table is in [results/full-report.md](results/full-report.md).

Anthropic reports porting its Messages API from Python to Rust with Claude writing most of the code and the Python service as the reference (shadow traffic, stage-by-stage diffs). Its post also says 98% of the ported tests passed while only 24% of production inputs matched. This lab reproduces that question at small scale: the same agent ports the same small service three ways, and a hidden holdout corpus grades every port. See [SOURCES.md](SOURCES.md) for exactly what was and was not claimed.

## Results

Full run, 27 November 2026 (25 trials, Sonnet 5.5, $7.89): [`results/full-report.md`](results/full-report.md). Pilot: [`results/pilot-report.md`](results/pilot-report.md).

| Arm | Mean holdout cases differing (of 35) | Pass load gate | Pass healthcheck | Pass all three |
|---|---|---|---|---|
| A plain | 5.4 | 0/5 | 3/5 | 0/5 |
| A2 + corpus file | 2.0 | 2/5 | 3/5 | 0/5 |
| B + oracle | 1.2 | 0/5 | 3/5 | 0/5 |
| C + oracle + skill | 0.6 | 1/5 | 4/5 | 0/5 |
| D + load tool | 0.2 | 5/5 | 5/5 | 4/5 |
| C2 = C with skill v2 (10 Dec) | 0.4 | 4/5 | 5/5 | 4/5 |

The oracle makes ports behave the same; it cannot see a slow query plan, a broken healthcheck or a sort on data the corpus lacks. A tool that measures load fixed the first in every trial.

Second model, GPT-6.2 Sol (3 trials each in arms A, C, D, OpenAI Agents SDK, $4.63): 0 holdout diffs and all three checks passed in **9 of 9** trials, including the plain arm. Sol started the old Python service itself and diffed against it, wrote tests, and never wrote the slow query. Details in the report's "Second model" section.

## Layout

| Path | What |
|---|---|
| `app/` | The "shopfront" service from `agent-oncall-showdown`, copied unchanged (FastAPI + Postgres + Redis + worker), and a compose file with a slot (`api-cand`) for the candidate port. |
| `corpus/build.py` | Builds the dev corpus (`corpus/dev.jsonl`, 33 cases) and the hidden holdout (`holdout/holdout.jsonl`, 35 cases; the last two, marked `v2`, were added after the pilot and before the full run): sampled shop traffic plus targeted cases for every route, bad input, missing ids, concurrency, and fault states (Postgres down, pool exhausted, Redis down, Redis errors, receipts volume full). |
| `oracle/` | The differential harness: replays a corpus against Python and the candidate from identical state, normalises with the rules in [`oracle/RULES.md`](oracle/RULES.md), and reports diffs by class (status, body, headers, side effects, transport). `oracle/selftest.py` proves it: Python-vs-Python = 0 diffs, and planted bugs are caught. |
| `skills/port-with-oracle/SKILL.md` | A reusable porting skill (Agent Skills format; works in Claude Code). Language-agnostic. |
| `harness/run.py` | Runs the arms with the Claude Agent SDK: A plain, A2 + corpus files (no runner), B + oracle tool, C + oracle + skill, D + a load-test tool. Grades each port on the holdout, the dev corpus, the original compose healthcheck, and a 20 s load gate against Python. One record per run in `results/runs.jsonl`, `--resume`. |
| `harness/report.py` | Summary table; excludes and counts provider errors. |
| `loadtest/` | Closed-loop load with the shop's traffic mix; CPU seconds per 1k requests, p50/p99, memory, image size, cold start, under equal container limits. |

## Run it

```bash
uv sync
docker compose -f app/compose.yaml up -d db cache api-py   # first start loads 2M products (~1 min)
uv run python corpus/build.py
uv run python -m oracle.selftest
uv run python -m harness.run --arms A,B,C --model claude-sonnet-5-5 --tag pilot
uv run python -m harness.report --tag pilot
uv run python -m harness.run --arms A,A2,B,C,D --repeat 5 --tag full --resume
uv run python -m harness.report --tag full
```

Rust is never installed on the host: agents build inside the official `rust:1.100.0-bookworm` image, and the graded image is whatever the agent's `Dockerfile` builds.

`.env` (git-ignored) holds `ANTHROPIC_API_KEY`. `app/service.env` is the service's own non-secret config (local Postgres password `shop`), copied from the original lab.
