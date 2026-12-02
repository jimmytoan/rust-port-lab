#!/usr/bin/env python3
"""Exercise the API against the supplied Postgres and Redis (without a worker).

Run the Rust binary first, then `python3 tests/smoke.py [http://localhost:8000]`.
For Redis inspection this test accepts the supplied stack's redis:// URL.
"""
import http.client
import json
import os
import pathlib
import socket
import sys
import urllib.parse
import uuid

url = urllib.parse.urlsplit(sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000")
redis_url = urllib.parse.urlsplit(os.environ["REDIS_URL"])


def request(method, path, status, body=None):
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=15)
    try:
        conn.request(method, path, body=body)
        res = conn.getresponse()
        raw = res.read()
        assert res.status == status, (path, status, res.status, raw)
        if method != "HEAD" and res.getheader("Content-Type") == "application/json":
            return json.loads(raw)
        return raw, dict((k.lower(), v) for k, v in res.getheaders())
    finally:
        conn.close()


def read_resp(f):
    line = f.readline().rstrip(b"\r\n")
    tag, value = line[:1], line[1:]
    if tag == b"+":
        return value
    if tag == b":":
        return int(value)
    if tag == b"$":
        size = int(value)
        if size < 0:
            return None
        result = f.read(size)
        assert f.read(2) == b"\r\n"
        return result
    if tag == b"*":
        return [read_resp(f) for _ in range(int(value))]
    raise RuntimeError(line)


def redis(*args):
    def send(sock, f, args):
        parts = [v if isinstance(v, bytes) else str(v).encode() for v in args]
        sock.sendall(f"*{len(parts)}\r\n".encode() + b"".join(
            f"${len(p)}\r\n".encode() + p + b"\r\n" for p in parts
        ))
        return read_resp(f)

    with socket.create_connection((redis_url.hostname, redis_url.port or 6379), timeout=5) as sock:
        with sock.makefile("rb") as f:
            if redis_url.password:
                credentials = [urllib.parse.unquote(redis_url.password)]
                if redis_url.username:
                    credentials.insert(0, urllib.parse.unquote(redis_url.username))
                send(sock, f, ["AUTH", *credentials])
            if redis_url.path.strip("/"):
                send(sock, f, ["SELECT", redis_url.path.strip("/")])
            return send(sock, f, args)


def main():
    tag = "rust-smoke-" + str(uuid.uuid4())
    cart = f"cart:{tag}"
    bad_cart = f"cart:{tag}-wrongtype"
    receipt = pathlib.Path(os.getenv("RECEIPTS_DIR", "/data/receipts"), f"{tag}.txt")
    queued = None
    try:
        assert request("GET", "/health", 200) == {"status": "ok"}
        assert request("HEAD", "/health", 405)[1]["allow"] == "GET"
        assert request("GET", "/health/?a=b", 307)[1]["location"].endswith("/health?a=b")
        assert "/orders/{oid}/receipt" in request("GET", "/openapi.json", 200)["paths"]
        products = request("GET", "/products", 200)
        assert len(products) == 20
        assert [p["price"] for p in products] == sorted(p["price"] for p in products)
        assert request("GET", "/products?category=cat-1&category=missing-category", 200) == []
        assert request("GET", "/products/+01.0", 200)["id"] == 1
        assert request("GET", "/products/no-id", 422)["detail"][0]["loc"] == ["path", "pid"]
        assert request("GET", "/products/-1", 404) == {"detail": "Not Found"}

        assert request("GET", f"/cart/{tag}", 200) == {}
        data = {"product_id": True, "other": "é🚀", "nums": [1e-6, -0.0, 10**22]}
        assert request("POST", f"/cart/{tag}", 200, json.dumps(data).encode("utf-16")) == {"ok": True}
        assert redis("HGET", cart, "True") == json.dumps(data).encode()
        assert 0 < redis("TTL", cart) <= 3600
        assert request("GET", f"/cart/{tag}", 200) == {"True": data}
        assert request("POST", f"/cart/{tag}", 500, "{}") == {"error": "internal error"}
        assert request("POST", f"/cart/{tag}", 500, "{") == {"error": "internal error"}
        redis("SET", bad_cart, "not a hash", "EX", 60)
        assert request("POST", f"/cart/{tag}-wrongtype", 500, '{"product_id":1}') == {"error": "cache error"}
        assert request("GET", f"/cart/{tag}-wrongtype", 500) == {"error": "cache error"}
        assert redis("GET", bad_cart) == b"not a hash"
        assert request("GET", "/metrics", 200)["cart"]["errors"] >= 4

        assert request("GET", f"/orders/{tag}/receipt", 404) == {"detail": "receipt not ready"}
        receipt.write_bytes("Crème\r\npaiement\rterminé".encode())
        raw, headers = request("GET", f"/orders/{tag}/receipt", 200)
        assert headers["content-type"] == "text/plain; charset=utf-8"
        assert raw.decode() == "Crème\npaiement\nterminé"
        receipt.write_bytes(b"\xff")
        assert request("GET", f"/orders/{tag}/receipt", 500) == {"error": "internal error"}

        assert request("POST", "/orders", 500, '{"user_id":"missing-items"}') == {"error": "internal error"}
        order = {"user_id": tag, "items": [{"product_id": 1}], "ignored": True}
        response = request("POST", "/orders", 202, json.dumps(order))
        queued = json.dumps({"id": response["id"], "user_id": tag, "items": order["items"]}).encode()
        assert uuid.UUID(response["id"]).version == 4 and response["status"] == "queued"
        assert queued in redis("LRANGE", "orders", 0, 100)
        assert request("GET", "/metrics", 200)["queue"]["orders_pending"] >= 1
    finally:
        redis("DEL", cart, bad_cart)
        if queued is not None:
            redis("LREM", "orders", 1, queued)
        receipt.unlink(missing_ok=True)
    print("smoke tests passed")


if __name__ == "__main__":
    main()
