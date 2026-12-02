DONE. Ported the service to Rust. `/work/Dockerfile` builds the replacement image, which listens on port 8000 and works with the existing Compose configuration and health check. `/work/source` was not modified.

The differential oracle passed all 33 cases with zero differences, including dependency outages, pool exhaustion, and a full receipts volume. Five Rust unit tests and 30 additional HTTP comparisons also passed.

Under the same load-test limits, Rust handled **943 requests/s** versus Python’s **828**, with no 5xx or transport errors. Peak memory fell from **61.0 MB to 5.2 MB**. Details and verification limits are in `PORT_NOTES.md`.