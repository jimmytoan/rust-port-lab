# Full-run plan (approved and run on 27 November 2026; results in `results/full-report.md`)

Done: pre-run changes, self-test, 5 arms x 5 trials ($7.89), final load tests. Not run: the optional GPT-6.1 Terra arm and the optional larger second target (each needs separate approval).

Based on the pilot (`results/pilot-report.md`): ports are cheap ($0.20 to $0.37, 2 to 7 minutes each), nearly correct in every arm, and all three were 30 times slower under load for the same SQL detail the oracle cannot see. The full run keeps the shopfront service and measures both halves of "safe": identical behaviour, and no hidden cost.

## Before the run (no model calls)

1. Grading adds: the original compose healthcheck run inside the candidate container; a 20 s load test per port (req/s, p99, 5xx count, CPU seconds per 1k requests, peak memory) against the same API limits as Python.
2. Holdout v2 adds a sparse-category case (inserted products priced 2.00 / 10.00 / 100.00, deleted in `finally`) and a `HEAD /health` case. Disclosed in the post as added after the pilot, before any full-run trial.
3. Oracle self-test re-run (Python vs Python 0 diffs; all planted bugs caught, plus one new planted bug: `ORDER BY` on a text cast, which only the sparse case catches).
4. Pilot runs are kept as `pilot` and not mixed into the full-run tables.

## Matrix

| Arm | What the agent gets | Trials (Sonnet 5.5) |
|---|---|---|
| A plain | Python source + task; may write its own tests | 5 |
| A2 corpus only | A + the dev corpus file (`oracle/dev.jsonl`) and rules, but no tool to run it | 5 |
| B oracle | A2 + `run_oracle` | 5 |
| C oracle + skill | B + `SKILL.md` | 5 |
| D oracle + skill + load | C + a `run_load` tool (same 20 s load test as grading, Python numbers shown alongside) | 5 |

A2 separates "knowing what is tested" from "being able to run it". D asks whether the skill's step 7 matters once the agent can actually run it; the pilot's C skipped it because it had no load tool.

Optional second model: GPT-6.1 Terra (`gpt-6.1-terra`) through the OpenAI Agents SDK with the same five tools, arms A, B, C, 3 trials each (needs a contestant module, about an hour of harness work).

Optional larger second target: if the user wants a stronger correctness signal, port a bigger open-source Python service (candidate: a FastAPI implementation of the RealWorld "Conduit" API: auth, users, articles, comments, tags, pagination, validation errors; a few thousand lines). Needs approval to download the repo and a licence check; same oracle, a new corpus. Not started.

## Cost and time

| Item | Runs | Est. cost | Est. time |
|---|---|---|---|
| Sonnet 5.5, 5 arms x 5 trials | 25 | $8 to $12 (pilot mean $0.29, D will cost more) | about 6 h (agent 3 to 10 min + grading about 8 min per run, sequential) |
| Load tests: Python 1 worker, Python 2 workers, best port per arm, each fixed by hand where it fails the load gate; 60 s x 3 repeats each | about 30 | $0 | about 1 h |
| GPT-6.1 Terra, 3 arms x 3 trials (optional) | 9 | $3 to $5 | about 2 h |
| **Total** | | **$11 to $17** (cap $25) | about 7 to 9 h, resumable (`--resume`) |

Per-run caps stay at 150 turns, $1.60 and 75 minutes (no pilot run came near them). Runs are sequential and the shared Docker host is checked first (`docker ps`); nothing else heavy should run alongside the load tests.

## Headline measures

- Holdout cases differing by class, per arm (mean and range over 5 trials), split into "seen class" and "novel" cases.
- Bugs the oracle caught that the agent's own testing missed: diffs in each oracle arm's first oracle run.
- Load gate: share of ports per arm that are not slower than Python (req/s within 10% and no extra 5xx), and the cause of each failure.
- Cost, turns, wall time, Rust lines, unwrap/expect, unsafe, tests written.
- Performance of the best correct port (fixed by hand only where noted) against Python at 1 worker and at workers = cores.

## Stop conditions

Stop and report if spend passes $20, if more than two runs in a row fail on harness errors, or if Python vs Python stops giving 0 diffs.
