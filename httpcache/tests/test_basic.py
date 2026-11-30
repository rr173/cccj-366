"""Basic correctness: miss, streaming, cache hit, headers and 404."""
from __future__ import annotations

import threading

import httpx
import pytest

from .conftest import (
    configure_origin,
    origin_hits,
    origin_url,
    proxy_url,
)

pytestmark = pytest.mark.usefixtures("proxy")


def test_full_body_on_miss_and_hit(origin, proxy) -> None:
    body = bytes((i * 7 + 3) % 256 for i in range(300_000))
    configure_origin(
        origin, "/doc", etag='"v1"', body=body, lang="en", max_age=60
    )

    r = httpx.get(proxy_url(proxy, "/doc"), timeout=30)
    assert r.status_code == 200
    assert r.content == body
    assert r.headers["ETag"] == '"v1"'
    assert "max-age=60" in r.headers["Cache-Control"]
    assert r.headers["Vary"] == "Accept-Language"
    assert r.headers["X-Cache"] == "MISS"
    assert origin_hits(origin, "/doc") == 1

    r2 = httpx.get(proxy_url(proxy, "/doc"), timeout=30)
    assert r2.status_code == 200
    assert r2.content == body
    assert r2.headers["X-Cache"] == "HIT"
    # The second request must never reach the origin.
    assert origin_hits(origin, "/doc") == 1


def test_streaming_first_byte_before_download_completes(origin, proxy) -> None:
    # ~400 KB delivered in slow chunks: first byte must arrive long before
    # the whole body has been downloaded.
    body = b"Z" * 400_000
    configure_origin(
        origin,
        "/slow",
        etag='"s1"',
        body=body,
        lang="en",
        chunk_pause=0.05,
    )
    got_first_byte = threading.Event()
    result: dict = {}

    def reader() -> None:
        with httpx.stream(
            "GET", proxy_url(proxy, "/slow"), timeout=30
        ) as r:
            result["status"] = r.status_code
            chunks = []
            for chunk in r.iter_bytes(4096):
                chunks.append(chunk)
                got_first_byte.set()
            result["body"] = b"".join(chunks)

    t = threading.Thread(target=reader)
    t.start()
    assert got_first_byte.wait(timeout=10)
    t.join(timeout=30)
    assert result["status"] == 200
    assert result["body"] == body


def test_404_is_cached_and_served_without_old_body(origin, proxy) -> None:
    r = httpx.get(proxy_url(proxy, "/missing"), timeout=10)
    assert r.status_code == 404
    first_hits = origin_hits(origin, "/missing")
    assert first_hits == 1

    r2 = httpx.get(proxy_url(proxy, "/missing"), timeout=10)
    assert r2.status_code == 404
    assert origin_hits(origin, "/missing") == first_hits

    # Now publish the resource: a cached 404 must eventually give way, but
    # only after its own freshness lifetime; purge to force revalidation.
    httpx.post(
        f"http://127.0.0.1:{proxy.port}/admin/purge/missing", timeout=10
    )
    configure_origin(
        origin, "/missing", etag='"born"', body=b"hello", lang="en"
    )
    r3 = httpx.get(proxy_url(proxy, "/missing"), timeout=10)
    assert r3.status_code == 200
    assert r3.content == b"hello"


def test_origin_404_replaces_existing_cached_body(origin, proxy) -> None:
    configure_origin(
        origin, "/gone-later", etag='"a"', body=b"first", lang="en"
    )
    r = httpx.get(proxy_url(proxy, "/gone-later"), timeout=10)
    assert r.content == b"first"

    # Delete at origin, then purge the cache so the next request re-fetches.
    reset = httpx.post(origin_url(origin, "/control/reset"), timeout=10)
    reset.raise_for_status()
    httpx.post(
        f"http://127.0.0.1:{proxy.port}/admin/purge/gone-later",
        timeout=10,
    )
    r2 = httpx.get(proxy_url(proxy, "/gone-later"), timeout=10)
    assert r2.status_code == 404

    # New requests must not receive the stale body anymore.
    r3 = httpx.get(proxy_url(proxy, "/gone-later"), timeout=10)
    assert r3.status_code == 404
    assert r3.content == b""


def test_no_stale_body_fallback_on_origin_failure(origin, proxy) -> None:
    body = b"cached-bytes"
    configure_origin(
        origin,
        "/fragile",
        etag='"f1"',
        body=body,
        lang="en",
        max_age=1,
    )
    r = httpx.get(proxy_url(proxy, "/fragile"), timeout=10)
    assert r.content == body

    # Let the entry go stale, then make the origin refuse connections.
    import time

    time.sleep(1.2)
    httpx.put(
        origin_url(origin, "/control/resource/fragile"),
        json={
            "lang": "en",
            "etag": '"f2"',
            "body": "x",
            "fail_connect": True,
            "max_age": 60,
        },
        timeout=10,
    )
    r2 = httpx.get(proxy_url(proxy, "/fragile"), timeout=15)
    assert r2.status_code == 502
    assert r2.content != body
