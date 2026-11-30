"""Single-flight coalescing, first-subscriber disconnect, late joiners."""
from __future__ import annotations

import threading
import time

import httpx
import pytest

from .conftest import configure_origin, origin_hits, proxy_url

pytestmark = pytest.mark.usefixtures("proxy")


class ClientResult:
    def __init__(self) -> None:
        self.ready = threading.Event()
        self.done = threading.Event()
        self.status: int | None = None
        self.body = b""
        self.error: Exception | None = None
        self.first_byte_at: float | None = None
        self.headers: httpx.Headers | None = None


def stream_client(url: str, result: ClientResult, *, read_delay: float = 0.0,
                  cancel_after_first_byte: bool = False) -> None:
    try:
        with httpx.stream("GET", url, timeout=30) as r:
            result.status = r.status_code
            result.headers = r.headers
            result.ready.set()
            chunks = []
            for chunk in r.iter_bytes(8192):
                if result.first_byte_at is None:
                    result.first_byte_at = time.monotonic()
                chunks.append(chunk)
                if read_delay:
                    time.sleep(read_delay)
                if cancel_after_first_byte:
                    break
            result.body = b"".join(chunks)
    except Exception as exc:  # noqa: BLE001
        result.error = exc
        result.ready.set()
    finally:
        result.done.set()


def test_concurrent_misses_share_one_origin_fetch(origin, proxy) -> None:
    body = b"A" * 200_000
    configure_origin(
        origin,
        "/coalesce",
        etag='"c1"',
        body=body,
        lang="en",
        chunk_pause=0.02,
    )
    url = proxy_url(proxy, "/coalesce")
    results = [ClientResult() for _ in range(6)]
    threads = []
    # Stagger starts slightly but well within the slow download window.
    for i, res in enumerate(results):
        t = threading.Thread(target=stream_client, args=(url, res))
        threads.append(t)
        t.start()
        time.sleep(0.03)

    for t in threads:
        t.join(timeout=40)

    for res in results:
        assert res.error is None
        assert res.status == 200
        assert res.body == body
    assert origin_hits(origin, "/coalesce") == 1


def test_first_subscriber_leaving_keeps_fetch_alive(origin, proxy) -> None:
    body = b"B" * 250_000
    configure_origin(
        origin,
        "/leader-leaves",
        etag='"l1"',
        body=body,
        lang="en",
        chunk_pause=0.03,
    )
    url = proxy_url(proxy, "/leader-leaves")

    first = ClientResult()
    t1 = threading.Thread(
        target=stream_client,
        args=(url, first),
        kwargs={"cancel_after_first_byte": True},
    )
    t1.start()
    assert first.ready.wait(10)

    # Second client joins while the origin download is still running.
    second = ClientResult()
    t2 = threading.Thread(target=stream_client, args=(url, second))
    time.sleep(0.1)
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=40)

    assert second.error is None
    assert second.status == 200
    assert second.body == body
    assert origin_hits(origin, "/leader-leaves") == 1

    # The completed response is now a normal cache hit for later clients.
    r = httpx.get(url, timeout=10)
    assert r.status_code == 200
    assert r.content == body
    assert r.headers["X-Cache"] == "HIT"
    assert origin_hits(origin, "/leader-leaves") == 1


def test_late_joiner_reads_from_byte_zero(origin, proxy) -> None:
    body = bytes((i * 13) % 256 for i in range(300_000))
    configure_origin(
        origin,
        "/late",
        etag='"j1"',
        body=body,
        lang="en",
        chunk_pause=0.04,
    )
    url = proxy_url(proxy, "/late")

    first = ClientResult()
    t1 = threading.Thread(target=stream_client, args=(url, first))
    t1.start()
    assert first.ready.wait(10)
    # Let roughly half the body flow before joining.
    time.sleep(0.8)
    assert first.first_byte_at is not None

    late = ClientResult()
    t2 = threading.Thread(target=stream_client, args=(url, late))
    t2.start()
    t1.join(timeout=40)
    t2.join(timeout=40)

    assert first.error is None and late.error is None
    assert first.body == body
    # The late joiner must receive the ENTIRE representation from byte 0,
    # not just the tail produced after it subscribed.
    assert late.body == body
    assert len(late.body) == len(body)
    assert origin_hits(origin, "/late") == 1


def test_all_clients_gone_aborts_origin_fetch(origin, proxy) -> None:
    body = b"C" * 500_000
    configure_origin(
        origin,
        "/everyone-leaves",
        etag='"e1"',
        body=body,
        lang="en",
        chunk_pause=0.05,
    )
    url = proxy_url(proxy, "/everyone-leaves")
    res = ClientResult()
    t = threading.Thread(
        target=stream_client,
        args=(url, res),
        kwargs={"cancel_after_first_byte": True},
    )
    t.start()
    assert res.ready.wait(10)
    t.join(timeout=10)

    # Give the proxy a moment to notice nobody needs the fetch anymore.
    time.sleep(1.0)

    # The half-downloaded object must never serve as a cache hit: a new
    # client triggers a fresh, complete origin fetch.
    r = httpx.get(url, timeout=30)
    assert r.status_code == 200
    assert r.content == body
    assert r.headers["X-Cache"] == "MISS"
