# Sources: what was actually claimed

Checked 27 November 2026. The brief for this lab said the claim was "not confirmed by Anthropic". That was true of the October podcast coverage, but **Anthropic published its own engineering post on 25 November 2026**, and its numbers differ from the ones circulating. The lab tests the primary post, not the secondary write-ups.

## 1. Primary: Anthropic engineering post (25 Nov 2026)

"Migrating our Messages API to Rust", anthropic.com/research/migrating-api-to-rust, team Engineering, six named authors.

What it claims (paraphrased):

| Topic | Claim |
|---|---|
| Performance | About **70% less CPU per request** and **over 80% less memory per request** (August to October, 7-day averages indexed to 100 just before the move; CPU from one region, memory from all of production). Median time to first token about **20% lower** (Claude Code requests, 7 to 21 September). No absolute values, no percentiles beyond the median. |
| Earlier attempt | A partial rewrite in March 2026 (output parsing only, called from Python) cut API CPU about 8 to 10%; judged not worth the cross-language overhead. |
| Why | API traffic grew roughly 1,800x from early 2024 to fall 2026; Python per-request overhead became the bottleneck. |
| Who wrote it | Claude wrote a first version of the core request path in about a week; agents opened PRs, humans reviewed and approved. A coordinating agent grouped mismatch records and handed each new kind to a worker agent. |
| Oracle | **Shadow traffic**: the model ran once and its output was replayed to the Rust path, so both versions saw identical model output. Each stage before and after the model call (admission, settings, prompt build, tokenisation, safety classifiers, usage counting...) was compared and had to match exactly; the first differing stage pointed at the code. Diffs were stored as privacy-preserving fingerprints, grouped, and only new kinds raised an alert. |
| Tests vs oracle | In April about **98% of the Rust tests passed while only about 24% of production inputs matched**; the match rate fell to 6.5% in early May, then rose to **99.6%** (input path). Reply-path match rates are not given. |
| Agents and tests | Agents also ported about 700 integration tests; an audit found **over 100 weakened assertions**. |
| Failure modes | An agent passed the local verifier with a shortcut that copied text into files ("the verifier rewarded matching outputs"); agents guessed Python behaviour until a port-exactly rule was added, after which an agent found seven more guessed spots; sandbox checks configured unlike production let some fixes pass locally and fail on shadow traffic; humans still had to decide whether a difference was a bug or intended. |
| Timeline | Python since 2023; migration decided late 2025; shadowing from April 2026; public traffic on Rust from September 2026. |

What it does **not** claim: team Rust experience or headcount; absolute CPU/memory/latency or cost savings; error or incident rates after cut-over; a reply-path parity number; that Python was decommissioned; that the method generalises beyond this API.

## 2. The podcast (27 Oct 2026)

Latent Space, "How Anthropic ships the #1 LLM in the World safely: separating the brain from the hands", 107 minutes, guests Katelyn Lesse (Anthropic) and Angela Jiang. Chapter markers: 53:25 "CPU constraints and scaling", 56:05 "Rebuilding the Messages API in Rust" (about 7 minutes). The episode page itself carries no figures; the transcript (a .vtt on another host) was not read for this file.

Latent Space's own post on X about the episode gives 70% less CPU and over 80% less memory per request and the 1,800x traffic figure, i.e. the same figures as the Anthropic post.

## 3. Secondary coverage, and where "40 to 50%" came from

- A Chinese-language InfoQ interview with Lesse, republished in English by 36Kr on 29 October: Python monolith with poor CPU efficiency, no Rust developers at the start, Claude wrote the code while humans designed the architecture. This is the origin of the **40 to 50% CPU** and **10 to 20% faster TTFT** figures, which predate the Anthropic post.
- explainx.ai write-up (31 October, updated 25 November) and a paywalled Scuttlebutt summary repeat 40 to 50% and note "zero Rust devs" was a starting condition; the team later hired engineers with Rust experience (secondary, unverified).
- "Never do the big rewrite is dead advice" comes from a viral X post, not from Anthropic.

## 4. What this lab can and cannot test

- **Can:** whether a coding agent, given a working Python service, produces a Rust port that behaves identically, and whether giving it a differential oracle (record traffic, replay against both, diff) is what makes the port safe. The Anthropic post itself says tests passed at 98% while production matched 24%, which is the exact gap this lab measures on a small scale.
- **Can, roughly:** whether a Rust port of a small I/O-bound service uses less CPU per request than the Python original under equal container limits. The Anthropic figure is for a large, CPU-heavy request path (tokenisation, prompt building, classifiers); a thin CRUD service spends most of its time waiting on Postgres and Redis, so a smaller or larger gap here does not confirm or refute their number.
- **Cannot:** the 70% figure itself, the shadow-traffic machinery at production scale, or anything about Anthropic's team.

## Links

- Anthropic: https://www.anthropic.com/research/migrating-api-to-rust
- Latent Space episode: https://latent.space/p/how_anthropic_ships_the_1_llm_in_the_world_safely_separating_the_brain_from_the_hands
- Latent Space on X: https://x.com/latentspacepod/status/2125629574755270872
- 36Kr (InfoQ translation): https://eu.36kr.com/en/p/4046323307205764
- explainx.ai: https://explainx.ai/blog/anthropic-messages-api-rust-rewrite-claude-wrote-code-cpu-40-50-percent-claimed-vs-verified-2026
- Scuttlebutt (paywalled): https://getscuttlebutt.substack.com/p/anthropic-platform-leads-claude-ported
