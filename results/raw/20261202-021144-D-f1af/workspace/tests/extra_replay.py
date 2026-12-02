"""Targeted comparison beyond the bundled corpus.

Run with the Python service's virtualenv (redis installed) against two
local instances sharing REDIS_URL and RECEIPTS_DIR. Use only a disposable
stack: the OOM case temporarily sets Redis's global memory limit.
"""
import http.client
import os
import sys
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import redis

reference, candidate = map(urlsplit, sys.argv[1:])
cache = redis.Redis.from_url(os.environ['REDIS_URL'])
user = 'port-test-' + uuid.uuid4().hex
key = f'cart:{user}'
receipt = Path(os.getenv('RECEIPTS_DIR', '/data/receipts')) / f'{user}.txt'


def call(target, method, path, data):
    with_connection = http.client.HTTPConnection(target.netloc, timeout=7)
    try:
        headers = {'Host': 'shop.example', 'Content-Type': 'text/plain'}
        with_connection.request(method, path, body=data, headers=headers)
        response = with_connection.getresponse()
        return (response.status, response.getheader('Content-Type'),
                response.getheader('Allow'), response.getheader('Location'),
                response.getheader('Content-Length'), response.read())
    finally:
        with_connection.close()


def compare(method, path, data=None):
    old = call(reference, method, path, data)
    new = call(candidate, method, path, data)
    assert old == new, (method, path, old, new)
    return old[0]


try:
    for data in (b'', b'[]', b'null', b'false', b'7', b'"text"', b'{}', b'{'):
        assert compare('POST', f'/cart/{user}', data) == 500
        assert compare('POST', '/orders', data) == 500
    assert not cache.exists(key)

    for data in (b'{"product_id":null,"x":123456789012345678901234567890}',
                 b'{"product_id":[1.0,true,"\\u00e9"],"x":1e-5}',
                 '{"product_id": "smile 🙂"}'.encode('utf-16'),
                 b'{"product_id":1, "note":"\\ud800", "qty":NaN}'):
        prior = None
        for target in (reference, candidate):
            cache.delete(key)
            out = call(target, 'POST', f'/cart/{user}', data)
            assert out[0] == 200, out
            assert 3580 < cache.ttl(key) <= 3600
            payload = cache.hgetall(key)
            if prior is not None:
                assert prior == payload, (prior, payload)
            prior = payload
        compare('GET', f'/cart/{user}')

    receipt.write_bytes(b'line 1\r\nline 2\rline 3\n')
    assert compare('GET', f'/orders/{user}/receipt') == 200
    receipt.write_bytes(b'\xff')
    assert compare('GET', f'/orders/{user}/receipt') == 500
    for path in ('/openapi.json', '/docs', '/redoc', '/docs/oauth2-redirect'):
        assert compare('GET', path) == 200
        assert compare('HEAD', path) == 200
    assert compare('HEAD', '/health') == 405
    assert compare('GET', '/products/%20%2B1.00%20') == 200
    assert compare('GET', '/products/999999999999999999999999') == 404
    assert compare('DELETE', '/cart/alice//?x=%2F') == 307

    before = cache.config_get('maxmemory')['maxmemory']
    policy = cache.config_get('maxmemory-policy')['maxmemory-policy']
    cache.delete(key)
    try:
        cache.config_set('maxmemory-policy', 'noeviction')
        cache.config_set('maxmemory', 1)
        assert compare('POST', f'/cart/{user}', b'{"product_id":10}') == 500
        assert compare('POST', '/orders', b'{"user_id":"x","items":[]}') == 500
        assert not cache.exists(key)
    finally:
        cache.config_set('maxmemory', before)
        cache.config_set('maxmemory-policy', policy)
finally:
    cache.delete(key)
    receipt.unlink(missing_ok=True)

print('Supplemental replay passed')
