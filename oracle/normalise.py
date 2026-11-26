"""The explicit normalisation rules. Everything not listed here is compared exactly.

Each rule names a difference that is allowed because it is not observable behaviour a client could rely on,
or because it is random by design. See oracle/RULES.md for the reasoning; keep the two in sync.
"""

from __future__ import annotations

import re

UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)

# R3: only these response headers are compared; all others (date, server, content-length, connection...) are ignored.
COMPARED_HEADERS = ("content-type", "allow")


def uuids(obj, sink: set) -> None:
    """Collect distinct uuids so R1 can still check how many there were."""
    if isinstance(obj, str):
        sink.update(m.lower() for m in UUID_RE.findall(obj))
    elif isinstance(obj, dict):
        for k, v in obj.items():
            uuids(k, sink)
            uuids(v, sink)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            uuids(v, sink)


def strip_uuids(obj):
    """R1: uuid4 values are random. Replace each with <uuid> (keys, values, file names, receipt text)."""
    if isinstance(obj, str):
        return UUID_RE.sub("<uuid>", obj)
    if isinstance(obj, dict):
        return {strip_uuids(k): strip_uuids(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [strip_uuids(v) for v in obj]
    return obj


def numbers(obj):
    """R2: JSON numbers compare by value (12 == 12.0); key order is ignored because dicts compare unordered."""
    if isinstance(obj, bool) or obj is None:
        return obj
    if isinstance(obj, (int, float)):
        return float(obj)
    if isinstance(obj, dict):
        return {k: numbers(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [numbers(v) for v in obj]
    return obj


def headers(h: dict) -> dict:
    """R3: compare content-type (lower-cased, spaces removed) and allow (as a sorted set of methods)."""
    out = {}
    for name in COMPARED_HEADERS:
        v = h.get(name)
        if v is None:
            out[name] = None
        elif name == "allow":
            out[name] = ",".join(sorted(x.strip().upper() for x in v.split(",") if x.strip()))
        else:
            out[name] = v.lower().replace(" ", "")
    return out


def metrics_body(body):
    """R4: /metrics latencies depend on timing. p50_ms/p95_ms become 'num' or None; a queue error message becomes
    '<str>' (the text comes from the client library). Counts and error counts are still compared exactly."""
    if not isinstance(body, dict):
        return body
    out = {}
    for k, v in body.items():
        if isinstance(v, dict):
            v = dict(v)
            for f in ("p50_ms", "p95_ms"):
                if f in v:
                    v[f] = None if v[f] is None else "num"
            if k == "queue" and "error" in v:
                v["error"] = "<str>"
        out[k] = v
    return out


PRODUCTS_LIMIT = 20


def price_ties(body):
    """R7: /products is `ORDER BY price LIMIT 20`; SQL leaves the order of equal prices unspecified (it follows the
    query plan, which can change between custom and generic prepared plans). Rows with equal price are sorted by id,
    and when the page is full, rows tied with the last price keep only their price, because LIMIT may cut that tie
    at a different row. Prices, their order, page length and every other row are still compared exactly."""
    if not (isinstance(body, list) and body and all(isinstance(r, dict) and "price" in r for r in body)):
        return body
    rows = sorted(body, key=lambda r: (r["price"], str(r.get("id"))))
    if [r["price"] for r in rows] != [r["price"] for r in body]:
        return body  # not ordered by price at all: leave it so the diff shows
    if len(rows) == PRODUCTS_LIMIT:
        last = rows[-1]["price"]
        rows = [r if r["price"] != last else {"price": last, "tie_at_limit": True} for r in rows]
    return rows


def response(path: str, resp: dict) -> dict:
    """Apply R1-R4 and R7 to one recorded response {status, headers, body, kind}."""
    body = resp.get("body")
    base = path.split("?")[0].rstrip("/")
    if base == "/metrics":
        body = metrics_body(body)
    elif base == "/products" and resp.get("status") == 200:
        body = price_ties(body)
    return {
        "status": resp["status"],
        "headers": headers(resp.get("headers") or {}),
        "body": numbers(strip_uuids(body)),
    }


def side_effects(snap: dict, unordered_lists: bool) -> dict:
    """R1 + R2 on the snapshot; R5: when a case runs requests concurrently, Redis list order is not compared."""
    snap = dict(snap)
    if isinstance(snap.get("receipts"), dict):  # file names hold uuids: compare as a sorted list, not a dict
        snap["receipts"] = [[k, v] for k, v in snap["receipts"].items()]
    s = numbers(strip_uuids(snap))
    for key in ("receipts", "orders"):  # rows/files were sorted by uuid, which R1 just erased: re-sort on content
        if isinstance(s.get(key), list):
            s[key] = sorted(s[key], key=repr)
    if unordered_lists and isinstance(s.get("redis"), dict):
        for k, v in s["redis"].items():
            if isinstance(v.get("value"), list):
                v["value"] = sorted(v["value"], key=repr)
    return s
