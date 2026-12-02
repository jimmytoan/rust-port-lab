"""Compare extra edge cases with both service processes running.

Usage: python tests/probe.py OLD_PORT RUST_PORT
Requires redis-py and a shared REDIS_URL and RECEIPTS_DIR. Uses isolated keys
and files and removes them even if a comparison fails.
"""
import http.client
import os
from pathlib import Path
import sys
from uuid import uuid4

import redis


def request(port, method, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request(method, path, body, {"Host": "api.test"})
        response = conn.getresponse()
        allow = sorted((response.getheader("allow") or "").replace(" ", "").split(","))
        return (
            response.status,
            response.getheader("content-type"),
            allow,
            response.getheader("location"),
            response.read(),
        )
    finally:
        conn.close()


def main(ports):
    r = redis.Redis.from_url(os.environ["REDIS_URL"])
    tag = f"port-probe-{uuid4()}"
    cart = f"/cart/{tag}"
    key = f"cart:{tag}"
    receipts = Path(os.getenv("RECEIPTS_DIR", "/data/receipts"))
    filename = receipts / f"{tag}.txt"
    receipt = f"/orders/{tag}/receipt"

    def compare(method, path, body=None):
        responses = [request(port, method, path, body) for port in ports]
        assert responses[0] == responses[1], (method, path, body, responses)

    try:
        for method, path in [
            ("HEAD", "/health"), ("GET", "/health%0A"),
            ("GET", "/products/%2B42.0"), ("GET", "/products/1_0.0"),
            ("GET", "/products/99999999999999999999999"),
            ("GET", "/products?category=cat-1&category=zzz"),
            ("GET", "/docs"), ("HEAD", "/openapi.json"),
            ("GET", "/openapi.json"), ("GET", "/redoc"),
            ("PUT", "/docs/oauth2-redirect"),
            ("GET", "/cart/a%2Fb"), ("GET", cart + "/?s=foo%20bar"),
        ]:
            compare(method, path)
        for body in [b"", b"null", b"[]", b'"string"', b"{}"]:
            compare("POST", "/orders", body)
        for body in [
            b"", b"true", b"[]", b"{}", b'{"product_id":null}',
            b'{"product_id":true}', b'{"product_id":-0.0}',
            b'{"product_id":1e-5}', b'{"product_id":1e16}',
            b'{"product_id":[true,null,"hi", {"x":3}]}',
            b'{"product_id":"\\ud800"}', b'{"product_id":3,"note":"\\ud800"}',
            b'{"product_id":Infinity}', b'{"product_id":"\\ud83d\\ude00"}',
            '{"product_id":"雪","n":-0}'.encode("utf-16"),
            b'{"product_id":123456789012345678901234567890}',
        ]:
            results = []
            for port in ports:
                r.delete(key)
                post = request(port, "POST", cart, body)
                results.append((post, r.hgetall(key), request(port, "GET", cart)))
            assert results[0] == results[1], (body, results)
        r.delete(key)
        for bad in [b"{", b"\xff", b"\xef\xbb\xbf{}", b"NaN"]:
            r.hset(key, "field", bad)
            compare("GET", cart)
        r.set(key, "wrong type")
        compare("GET", cart)
        compare("POST", cart, b'{"product_id":1}')
        for data in [b"", b"a\r\nb\rc\n", b"\xff"]:
            filename.write_bytes(data)
            compare("GET", receipt)
        filename.unlink()
        filename.mkdir()
        compare("GET", receipt)
        filename.rmdir()
        compare("GET", receipt)
    finally:
        r.delete(key)
        if filename.is_dir():
            filename.rmdir()
        else:
            filename.unlink(missing_ok=True)
    print("Supplemental HTTP and Redis differential probes passed")


if __name__ == "__main__":
    main([int(port) for port in sys.argv[1:3]])
