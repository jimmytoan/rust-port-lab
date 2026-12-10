---
name: port-with-oracle
description: Port a working service or module to another language (or framework) without changing its behaviour, using the existing implementation as a test oracle. Use when asked to rewrite, port, migrate or re-implement working code "with identical behaviour", e.g. Python to Rust, Node to Go, Flask to FastAPI. Not for redesigns where behaviour is meant to change.
---

# Port with the old code as the oracle

The old implementation is the specification. Your tests describe what you *think* it does; the oracle shows what it *does*. Ports go wrong in the places nobody writes tests for: error paths, defaults, serialisation details, side effects, behaviour under failure, and cost under load. This process puts those first.

An oracle that replays one request at a time is blind to three things: how the new code performs under concurrent load, how it is deployed (health checks, start-up, configuration), and inputs the recorded traffic never contains. Each has its own step below; none is optional.

## Rules

1. **Port exactly.** Reproduce observable behaviour, including quirks and bugs (odd status codes, off-by-one statistics, unvalidated input that is accepted). Do not fix, tidy or "improve" behaviour during the port. If something looks wrong, write it down in `PORT_NOTES.md` and keep it identical. Fixes are a separate change, after the port.
2. **Never guess.** When you are unsure what the old code does, read its source and its framework's source, or ask the oracle with a request that exercises it. A guess that passes your own test is still a guess.
3. **The oracle decides, but it is not the only check.** A difference the oracle reports is a bug in the port until you can explain, in writing, why it is not observable behaviour. Do not weaken the oracle or its rules to make a diff disappear, and do not special-case its inputs. Zero diffs means the replayed requests match; it says nothing about load, deployment or unrecorded inputs.
4. **A missing tool is a blocker to work around, not a step to skip.** If you have no oracle, no load tool or no way to run the deployment's checks, build a small one from what you do have (run the old implementation next to the new one; a loop of concurrent requests; the health-check command run by hand). If you truly cannot, say so in the final report as an unverified risk.

## Process

### 1. Inventory behaviour (before writing any new code)

Write `PORT_NOTES.md` with one row per behaviour, not per function:

- every entry point (route, method, CLI command, message type), its inputs, defaults and outputs: status codes, body shape, field types (int vs float vs string), field order if anyone could depend on it, content types and other headers;
- every error path: what the framework does on bad input (validation errors have a specific body shape), missing records, malformed bodies, unknown routes, wrong methods (including `HEAD` and `OPTIONS`, which frameworks answer differently), path segments with encoded separators (`%2F`, `..`); which exception handler catches what, and in which order;
- every side effect: database writes, cache keys and their TTLs, queue messages and their exact payload, files written or read, metrics counters;
- behaviour under dependency failure: database down, connection pool exhausted (pool size and wait timeout), cache down, cache returning errors, disk full or unwritable;
- every data-access statement: the exact query text, and which indexes it relies on;
- deployment: how it is started, its health or readiness check (the exact command, and what that command needs inside the image), every environment variable read, and its default.

Read the framework's defaults too (validation error format, 404/405 bodies, how unhandled exceptions are rendered, whether connections are reused after errors). They are behaviour.

### 2. Record traffic

Build a corpus of request/response pairs from the old implementation: normal traffic (sample real logs or the load generator), plus targeted cases for every row in the inventory, including each fault state. Each case must start from a known state (reset database, cache, files) so it is repeatable.

Recorded traffic only contains the data that happened to exist. Add cases for inputs outside that distribution: sparse or extreme values (one row, very large and very small numbers, values that sort differently as text than as numbers), unicode, and the encoded paths from the inventory.

### 3. Build and run the oracle before porting

The oracle replays the corpus against old and new from identical state and reports differences by class: **status, body, headers, side effects** (rows, keys, queue messages, files), and transport errors (timeouts, dropped connections).

- Normalise only what is random or not observable (generated ids, timestamps, header order, JSON key order) and keep the list of rules short and written down.
- Self-test it first: old-vs-old must give zero differences, and a handful of deliberately planted bugs (wrong status, missing header, off-by-one, changed error body, missing side effect) must each be caught. An oracle that has never caught a bug proves nothing.
- If you are given no oracle, make the smallest one you can: run the old implementation next to the new one and send both the same requests.

### 4. Port route by route, measuring as you go

Port the smallest end-to-end slice first (health check, one read route) so the build, container and wiring are proven early. At that first slice:

- **run the deployment's own health check exactly as the deployment runs it**, inside the built image (or the same base image with the same files), and confirm it passes. A health check that cannot run in the new image means the service is never marked healthy;
- **run a short load test** of old and new under identical resource limits and record throughput, p99 latency and error count. This is the baseline every later change is compared with.

Then one entry point at a time, running the oracle after each. Match the old resource limits (pool sizes, timeouts) exactly; they show up as behaviour under load and failure.

### 5. Drive the diffs to zero, by class

Work through oracle output by class, most common first. For each difference: find the line in the old code (or framework) that produces the old behaviour, reproduce it, rerun. Expect one root cause to explain many diffs.

**Fix the class, not the instance.** When the oracle flags one route (a header, a 405 body, a status), find every other route the framework treats the same way and fix them all, even those the corpus does not exercise. Re-run the whole corpus, not only the failing case, after each fix.

### 6. Check the fault paths and the data paths on purpose

Zero diffs on happy paths is the halfway point.

- Confirm each failure mode in the inventory has at least one corpus case and that it matches: dependency down, dependency returning errors, pool exhaustion, storage full, invalid input of every shape (wrong type, missing field, wrong JSON type, empty body). If the corpus lacks a case, add it, record it from the old implementation, and replay.
- **For every query you wrote or changed, compare its plan with the old query's plan** (`EXPLAIN` or the equivalent) on realistic data. A cast, function or alias on a column you sort or filter by can stop the database from using its index; the results stay identical and the cost multiplies. In SQL, `ORDER BY name` may refer to an output column, not the table column.

### 7. Measure performance again before calling it done

Load-test old and new under identical resource limits, with the old implementation at its fair production setting (for example worker count equal to cores), and report throughput, p50/p99 latency, error count, CPU per request and memory. The new implementation must not be slower or less reliable than the old at the same limits; if it is, find the cause before anything else. Speed gained by dropping behaviour is not a speed-up.

## Done means

- builds and starts in the same deployment slot (same config, port, health check), and **the deployment's own health check passes inside the built image**;
- zero oracle differences on the full corpus, or each remaining one listed in `PORT_NOTES.md` with the reason it is not observable;
- every fault state in the inventory exercised at least once;
- every rewritten query's plan checked against the old one;
- a load test at identical limits shows no loss of throughput and no new errors;
- no new panics or crashes on bad input (no unchecked unwraps on request data, no unsafe code without a reason);
- anything you could not verify is listed in the final report as a risk.
