"""Supplemental exact HTTP comparison (no fault injection into the stack).

Run with: python3 tests/probe.py OLD_PORT NEW_PORT
The targets must share the mounted receipts directory and a reachable cache.
"""
import http.client
import os
from pathlib import Path
import sys
import uuid

old, new = map(int, sys.argv[1:])
name = f"port-test-{uuid.uuid4()}"
receipts = Path(os.environ.get("RECEIPTS_DIR", "/data/receipts"))
fixtures = {receipts / f"{name}.txt": b"a\r\nb\rc\n", receipts / f"{name}-invalid.txt": b"\xff"}


def call(port, method, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, path, body, {"Host": "shop.test", "Content-Type": "text/plain"})
        res = conn.getresponse()
        return res.status, tuple(res.getheader(h) for h in ("content-type", "allow", "location", "content-length")), res.read()
    finally:
        conn.close()


cases = [("GET", p) for p in ("/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json", "/health///?x=1", "/products/+001_2.00", "/products/1.20", "/products/%EF%BC%91", "/products?category=cat-1&category=missing", f"/orders/{name}/receipt", f"/orders/{name}-invalid/receipt")]
cases.extend([("HEAD", "/health"), ("HEAD", "/docs"), ("OPTIONS", "/cart/a%2Fb"), ("PUT", "/cart/a%20b/")])
for body in (b"", b"null", b"42", b"[]", b"true", b'"value"', b'{"wrong":1}', b'{"user_id":1,}'):
    cases.extend([("POST", f"/cart/{name}", body), ("POST", "/orders", body)])

try:
    for file, data in fixtures.items():
        file.write_bytes(data)
    for case in cases:
        a, b = call(old, *case), call(new, *case)
        assert a == b, (case, a, b)
finally:
    for file in fixtures:
        file.unlink(missing_ok=True)
print(f"Matched {len(cases)} supplemental requests")
