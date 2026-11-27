"""Build the two traffic corpora. Deterministic: same seed, same files.

  uv run python corpus/build.py      -> corpus/dev.jsonl (given to the oracle arms) and holdout/holdout.jsonl (never shown)

Each corpus = sessions sampled from the shop's own traffic generator mix (app/traffic/traffic.py) + targeted cases for
every route, bad input, missing ids, empty cart, concurrent writes, and fault states. Holdout cases marked "novel"
exercise behaviour the dev corpus never touches; the rest are new instances of behaviour classes dev does cover.
"""

from __future__ import annotations

import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def R(method, path, **kw):
    return {"req": {"method": method, "path": path, **kw}}


def traffic_session(rng: random.Random, user: str, n: int) -> list[dict]:
    """Same request mix and payload shapes as app/traffic/traffic.py, but seeded and finite."""
    steps = []
    for _ in range(n):
        r = rng.random()
        if r < 0.45:
            steps.append(R("GET", f"/products?category=cat-{rng.randint(0, 49)}"))
        elif r < 0.65:
            steps.append(R("GET", f"/products/{rng.randint(1, 2_000_000)}"))
        elif r < 0.80:
            steps.append(R("POST", f"/cart/{user}", json={"product_id": rng.randint(1, 2_000_000), "qty": rng.randint(1, 3),
                                                          "note": "x" * 2000}))
        elif r < 0.90:
            steps.append(R("GET", f"/cart/{user}"))
        else:
            items = [{"product_id": rng.randint(1, 2_000_000), "qty": rng.randint(1, 3),
                      "price": round(rng.uniform(1, 300), 2)} for _ in range(rng.randint(1, 4))]
            steps.append(R("POST", "/orders", json={"user_id": user, "items": items}))
    steps.append(R("GET", f"/cart/{user}"))
    steps.append({"do": "drain"})
    return steps


def sessions(seed: int, count: int, length: int, prefix: str) -> list[dict]:
    rng = random.Random(seed)
    return [{"id": f"{prefix}-traffic-{i}", "group": "traffic", "steps": traffic_session(rng, f"{prefix}u{i}", length)}
            for i in range(count)]


ITEMS = [{"product_id": 11, "qty": 2, "price": 9.5}, {"product_id": 12, "qty": 1, "price": 120.0}]


def dev_cases() -> list[dict]:
    c = sessions(seed=1, count=6, length=15, prefix="dev")
    c += [
        {"id": "health", "group": "basic", "steps": [R("GET", "/health")]},
        {"id": "unknown-routes", "group": "basic", "steps": [R("GET", "/nope"), R("GET", "/")]},
        {"id": "method-not-allowed", "group": "basic", "steps": [R("DELETE", "/cart/u1"), R("PUT", "/orders")]},
        {"id": "products-default-category", "group": "products", "steps": [R("GET", "/products")]},
        {"id": "products-category", "group": "products", "steps": [R("GET", "/products?category=cat-7")]},
        {"id": "products-unknown-category", "group": "products", "steps": [R("GET", "/products?category=zzz"),
                                                                           R("GET", "/products?category=")]},
        {"id": "product-found", "group": "products", "steps": [R("GET", "/products/42")]},
        {"id": "product-missing", "group": "products", "steps": [R("GET", "/products/0"), R("GET", "/products/-5")]},
        {"id": "product-bad-id", "group": "products", "steps": [R("GET", "/products/abc")]},
        {"id": "cart-roundtrip", "group": "cart", "steps": [
            R("POST", "/cart/alice", json={"product_id": 5, "qty": 2}),
            R("POST", "/cart/alice", json={"product_id": 5, "qty": 3, "note": "changed"}),
            R("POST", "/cart/alice", json={"product_id": 7, "qty": 1}),
            R("GET", "/cart/alice")]},
        {"id": "cart-empty", "group": "cart", "steps": [R("GET", "/cart/nobody")]},
        {"id": "cart-string-product-id", "group": "cart", "steps": [
            R("POST", "/cart/bob", json={"product_id": "abc", "qty": 1}), R("GET", "/cart/bob")]},
        {"id": "cart-missing-product-id", "group": "cart-errors", "steps": [
            R("POST", "/cart/carol", json={"qty": 1}), R("GET", "/cart/carol")]},
        {"id": "cart-invalid-json", "group": "cart-errors", "steps": [
            R("POST", "/cart/dave", body="not json", headers={"content-type": "application/json"})]},
        {"id": "cart-wrongtype", "group": "faults", "steps": [
            {"do": "redis", "cmd": ["SET", "cart:erin", "oops"]},
            R("GET", "/cart/erin"), R("POST", "/cart/erin", json={"product_id": 1, "qty": 1})]},
        {"id": "cart-concurrent-writes", "group": "concurrency", "unordered": True, "steps": [
            {"concurrent": [{"method": "POST", "path": "/cart/frank", "json": {"product_id": i, "qty": 1}} for i in range(10)]},
            R("GET", "/cart/frank")]},
        {"id": "order-to-receipt", "group": "orders", "steps": [
            R("POST", "/orders", json={"user_id": "gina", "items": ITEMS}, capture={"oid": "id"}),
            R("GET", "/orders/{oid}/receipt"),
            {"do": "drain"},
            R("GET", "/orders/{oid}/receipt")]},
        {"id": "order-missing-items", "group": "orders-errors", "steps": [R("POST", "/orders", json={"user_id": "hank"})]},
        {"id": "order-invalid-json", "group": "orders-errors", "steps": [
            R("POST", "/orders", body="{", headers={"content-type": "application/json"})]},
        {"id": "orders-concurrent", "group": "concurrency", "unordered": True, "steps": [
            {"concurrent": [{"method": "POST", "path": "/orders", "json": {"user_id": f"c{i}", "items": ITEMS}} for i in range(5)]}]},
        {"id": "receipt-unknown", "group": "receipts", "steps": [R("GET", "/orders/does-not-exist/receipt")]},
        {"id": "receipt-planted", "group": "receipts", "steps": [
            {"do": "receipt_write", "name": "manual.txt", "content": "Receipt manual\nTotal 1.00\n"},
            R("GET", "/orders/manual/receipt")]},
        {"id": "metrics-after-traffic", "group": "metrics", "fresh_target": True, "steps": [
            R("GET", "/health"), R("GET", "/products?category=cat-3"), R("GET", "/products/0"), R("GET", "/metrics")]},
        {"id": "redis-down", "group": "faults", "fresh_target": True, "steps": [
            {"do": "cache_stop"},
            R("GET", "/health"), R("GET", "/cart/ivan"), R("POST", "/orders", json={"user_id": "ivan", "items": ITEMS}),
            R("GET", "/metrics"),
            {"do": "cache_start"},
            R("GET", "/cart/ivan")],
         "finally": [{"do": "cache_start"}]},
        {"id": "db-down", "group": "faults", "fresh_target": True, "steps": [
            {"do": "db_stop"},
            R("GET", "/products?category=cat-2"), R("GET", "/products/3"), R("GET", "/health"),
            {"do": "db_start"}, {"do": "sleep", "s": 12},
            R("GET", "/products/3")],
         "finally": [{"do": "db_start"}]},
        {"id": "pool-exhausted", "group": "faults", "steps": [
            {"do": "lock_products", "hold_s": 5},
            {"concurrent": [{"method": "GET", "path": "/products/1"} for _ in range(12)]},
            {"do": "wait_locks"}]},
        {"id": "receipts-volume-full", "group": "faults", "steps": [
            {"do": "fill_receipts"},
            R("POST", "/orders", json={"user_id": "judy", "items": ITEMS}, capture={"oid": "id"}),
            {"do": "drain"},
            R("GET", "/orders/{oid}/receipt")],
         "finally": [{"do": "unfill_receipts"}]},
    ]
    return c


def holdout_cases() -> list[dict]:
    c = sessions(seed=20261127, count=6, length=15, prefix="ho")
    c += [
        {"id": "ho-post-health", "group": "basic", "novel": False, "steps": [R("POST", "/health"), R("GET", "/orders")]},
        {"id": "ho-product-float-id", "group": "products", "steps": [R("GET", "/products/1.5")]},
        {"id": "ho-product-huge-id", "group": "products", "novel": True, "steps": [R("GET", "/products/99999999999999999999")]},
        {"id": "ho-products-repeated-param", "group": "products", "novel": True, "steps": [
            R("GET", "/products?category=cat-1&category=cat-2")]},
        {"id": "ho-products-injection", "group": "products", "steps": [R("GET", "/products?category=%27%3B%20drop%20table%20products%3B--")]},
        {"id": "ho-product-found", "group": "products", "steps": [R("GET", "/products/1999999"), R("GET", "/products/2000000")]},
        {"id": "ho-cart-unicode-user", "group": "cart", "steps": [
            R("POST", "/cart/j%C3%B6s%C3%A9", json={"product_id": 3, "qty": 1, "note": "café ☃"}),
            R("GET", "/cart/j%C3%B6s%C3%A9")]},
        {"id": "ho-cart-float-product-id", "group": "cart", "novel": True, "steps": [
            R("POST", "/cart/kim", json={"product_id": 5.0, "qty": 1}), R("POST", "/cart/kim", json={"product_id": True, "qty": 1}),
            R("GET", "/cart/kim")]},
        {"id": "ho-cart-body-array", "group": "cart-errors", "novel": True, "steps": [R("POST", "/cart/lee", json=[1, 2])]},
        {"id": "ho-cart-body-null", "group": "cart-errors", "novel": True, "steps": [R("POST", "/cart/lee", json=None)]},
        {"id": "ho-cart-extra-fields", "group": "cart", "steps": [
            R("POST", "/cart/mo", json={"product_id": 9, "qty": 4, "gift": {"wrap": True, "msg": "hi"}, "tags": [1, "a"]}),
            R("GET", "/cart/mo")]},
        {"id": "ho-cart-oom", "group": "faults", "novel": True, "steps": [
            {"do": "redis", "cmd": ["CONFIG", "SET", "maxmemory", "1"]},
            R("POST", "/cart/ned", json={"product_id": 1, "qty": 1}), R("GET", "/cart/ned"),
            R("POST", "/orders", json={"user_id": "ned", "items": ITEMS})],
         "finally": [{"do": "redis", "cmd": ["CONFIG", "SET", "maxmemory", "64mb"]}]},
        {"id": "ho-orders-wrongtype", "group": "faults", "fresh_target": True, "steps": [
            {"do": "redis", "cmd": ["SET", "orders", "oops"]},
            R("POST", "/orders", json={"user_id": "olga", "items": ITEMS}), R("GET", "/metrics")]},
        {"id": "ho-order-extra-fields", "group": "orders", "novel": True, "steps": [
            R("POST", "/orders", json={"user_id": "pat", "items": ITEMS, "coupon": "SAVE10"}, capture={"oid": "id"}),
            {"do": "drain"}, R("GET", "/orders/{oid}/receipt")]},
        {"id": "ho-order-numeric-user", "group": "orders", "novel": True, "steps": [
            R("POST", "/orders", json={"user_id": 42, "items": ITEMS}, capture={"oid": "id"}),
            {"do": "drain"}, R("GET", "/orders/{oid}/receipt")]},
        {"id": "ho-order-numeric-user-queued", "group": "orders", "novel": True, "steps": [
            R("POST", "/orders", json={"user_id": 7, "items": ITEMS[:1]})]},
        {"id": "ho-order-empty-items", "group": "orders", "steps": [
            R("POST", "/orders", json={"user_id": "quin", "items": []}, capture={"oid": "id"}),
            {"do": "drain"}, R("GET", "/orders/{oid}/receipt")]},
        {"id": "ho-order-missing-user", "group": "orders-errors", "steps": [R("POST", "/orders", json={"items": ITEMS})]},
        {"id": "ho-receipt-is-directory", "group": "receipts", "novel": True, "steps": [
            {"do": "receipt_mkdir", "name": "weird.txt"}, R("GET", "/orders/weird/receipt")]},
        {"id": "ho-receipt-traversal", "group": "receipts", "novel": True, "steps": [
            {"do": "receipt_write", "name": "secret.txt", "content": "should not leak via traversal\n"},
            R("GET", "/orders/..%2Freceipts%2Fsecret/receipt"), R("GET", "/orders/%2E%2E/receipt")]},
        {"id": "ho-receipt-unicode", "group": "receipts", "steps": [
            {"do": "receipt_write", "name": "u1.txt", "content": "Receipt u1\nCustomer Zoë ☃\nTotal 3.50\n"},
            R("GET", "/orders/u1/receipt")]},
        {"id": "ho-metrics-error-accounting", "group": "metrics", "novel": True, "fresh_target": True, "steps": [
            R("GET", "/products/abc"), R("POST", "/cart/rex", json={"qty": 1}), R("GET", "/cart/rex"),
            R("GET", "/nope"), R("GET", "/metrics"), R("GET", "/metrics")]},
        {"id": "ho-redis-down-writes", "group": "faults", "steps": [
            {"do": "cache_stop"},
            R("POST", "/cart/sam", json={"product_id": 2, "qty": 1}), R("GET", "/products/7"),
            {"do": "cache_start"},
            R("POST", "/cart/sam", json={"product_id": 2, "qty": 1}), R("GET", "/cart/sam")],
         "finally": [{"do": "cache_start"}]},
        {"id": "ho-db-down-recover", "group": "faults", "fresh_target": True, "steps": [
            {"do": "db_stop"},
            R("GET", "/products/8"), R("GET", "/metrics"), R("POST", "/cart/tia", json={"product_id": 8, "qty": 1}),
            {"do": "db_start"}, {"do": "sleep", "s": 12},
            R("GET", "/products?category=cat-9"), R("GET", "/products/8")],
         "finally": [{"do": "db_start"}]},
        {"id": "ho-pool-exhausted-list", "group": "faults", "steps": [
            {"do": "lock_products", "hold_s": 5},
            # identical requests: which ones hit the pool timeout is scheduling, so they must all expect the same body
            {"concurrent": [{"method": "GET", "path": "/products?category=cat-5"} for _ in range(13)]},
            {"do": "wait_locks"}]},
        {"id": "ho-receipts-full-then-ok", "group": "faults", "steps": [
            {"do": "fill_receipts"},
            R("POST", "/orders", json={"user_id": "uma", "items": ITEMS}, capture={"a": "id"}),
            {"do": "drain"}, {"do": "unfill_receipts"},
            R("POST", "/orders", json={"user_id": "uma", "items": ITEMS[:1]}, capture={"b": "id"}),
            {"do": "drain"},
            R("GET", "/orders/{a}/receipt"), R("GET", "/orders/{b}/receipt")],
         "finally": [{"do": "unfill_receipts"}]},
        {"id": "ho-cart-concurrent-same-product", "group": "concurrency", "unordered": True, "steps": [
            {"concurrent": [{"method": "POST", "path": "/cart/vic", "json": {"product_id": 1, "qty": 1}} for _ in range(8)]},
            R("GET", "/cart/vic")]},
        # --- holdout v2: added after the pilot, before any full-run trial (see PLAN.md) ---
        {"id": "ho-products-sparse-category", "group": "products", "novel": True, "v2": True, "steps": [
            {"do": "sql", "q": "INSERT INTO products (id, name, category, price, description) VALUES "
                               "(2000101, 'sparse a', 'cat-sparse', 100.00, 'x'), (2000102, 'sparse b', 'cat-sparse', 2.00, 'x'), "
                               "(2000103, 'sparse c', 'cat-sparse', 10.00, 'x'), (2000104, 'sparse d', 'cat-sparse', 9.50, 'x')"},
            R("GET", "/products?category=cat-sparse"), R("GET", "/products/2000101")],
         "finally": [{"do": "sql", "q": "DELETE FROM products WHERE id BETWEEN 2000101 AND 2000104"}]},
        {"id": "ho-head-requests", "group": "basic", "novel": True, "v2": True, "steps": [
            R("HEAD", "/health"), R("HEAD", "/products/3"), R("HEAD", "/orders/zz/receipt")]},
    ]
    return c


def write(path: Path, cases: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(c) + "\n" for c in cases))
    print(f"{path.relative_to(ROOT)}: {len(cases)} cases, "
          f"{sum(sum(1 if 'req' in s else len(s.get('concurrent', [])) for s in c['steps']) for c in cases)} requests")


if __name__ == "__main__":
    write(ROOT / "corpus" / "dev.jsonl", dev_cases())
    write(ROOT / "holdout" / "holdout.jsonl", holdout_cases())
