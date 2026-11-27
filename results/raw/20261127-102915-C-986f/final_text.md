DONE. The Rust port builds from `/work/Dockerfile` and listens on port 8000. The oracle run covered all 33 corpus cases and reported zero differences in status, body, headers, side effects and transport. That includes the Redis-down, Postgres-down, pool-exhaustion and full-receipts-volume cases.

- **Healthcheck:** compose's healthcheck calls `python -c ...`, so the runtime image installs `python` just for that.
- **Not covered:** the Python service accepts `NaN` and `Infinity` in JSON bodies, and this port returns 500 for them. I also only approximated pydantic's integer-string parsing for `/products/{pid}`. The corpus doesn't exercise either.
- **What I didn't run:** I didn't run the oracle against planted bugs or old-vs-old to check that it catches differences. I also didn't do the performance comparison from the skill.
- **Notes:** `PORT_NOTES.md` records the quirks I kept, such as which failures count towards `/metrics` errors.

The code is in `/work/src/main.rs`.