"""Stale revalidation: conditional 304 refresh and 200 replacement."""
from __future__ import annotations

import threading
import time

import httpx
import pytest

from .conftest import configure_origin, origin_hits, proxy_url

pytestmark = pytest.mark.usefixtures("proxy")


def test_stale_first_request_uses_conditional_get_and_304_refreshes(
    origin, proxy
) -> None:
    body = b"immutable-bytes-v1"
    configure_origin(
        origin,
        "/revalidate",
        etag='"v1"',
        body=body,
        lang="en",
        max_age=1,
    )
    url = proxy_url(proxy, "/revalidate")
    r = httpx.get(url, timeout=10)
    assert r.content == body
    assert origin_hits(origin, "/revalidate") == 1

    time.sleep(1.2)  # entry is now stale

    r2 = httpx.get(url, timeout=10)
    assert r2.status_code == 200
    # 304 keeps serving the original stored bytes.
    assert r2.content == body
    assert r2.headers["X-Cache"] == "REFRESH-304"
    assert origin_hits(origin, "/revalidate") == 2

    # Fresh again: no origin hit.
    r3 = httpx.get(url, timeout=10)
    assert r3.headers["X-Cache"] == "HIT"
    assert r3.content == body
    assert origin_hits(origin, "/revalidate") == 2


def test_concurrent_stale_visitors_coalesce_on_one_revalidation(
    origin, proxy
) -> None:
    body = b"shared-stale" * 1000
    configure_origin(
        origin,
        "/stale-shared",
        etag='"s1"',
        body=body,
        lang="en",
        max_age=1,
        chunk_pause=0.05,
    )
    url = proxy_url(proxy, "/stale-shared")
    assert httpx.get(url, timeout=10).content == body
    time.sleep(1.2)

    results: list[httpx.Response] = []
    errors: list[Exception] = []

    def visitor() -> None:
        try:
            results.append(httpx.get(url, timeout=30))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=visitor) for _ in range(5)]
    for t in threads:
        t.start()
        time.sleep(0.05)
    for t in threads:
        t.join(timeout=35)

    assert not errors
    assert len(results) == 5
    for r in results:
        assert r.status_code == 200
        assert r.content == body
    # Exactly one conditional request for the whole group.
    assert origin_hits(origin, "/stale-shared") == 2


def test_200_on_revalidation_builds_new_representation(origin, proxy) -> None:
    old_body = b"old-representation"
    configure_origin(
        origin,
        "/replace",
        etag='"old"',
        body=old_body,
        lang="en",
        max_age=1,
    )
    url = proxy_url(proxy, "/replace")
    assert httpx.get(url, timeout=10).content == old_body
    time.sleep(1.2)

    new_body = b"brand-new-representation"
    configure_origin(
        origin,
        "/replace",
        etag='"new"',
        body=new_body,
        lang="en",
        max_age=60,
    )
    r = httpx.get(url, timeout=10)
    assert r.status_code == 200
    assert r.content == new_body
    assert r.headers["ETag"] == '"new"'
    assert r.headers["X-Cache"] == "MISS"

    r2 = httpx.get(url, timeout=10)
    assert r2.content == new_body
    assert r2.headers["X-Cache"] == "HIT"


def test_reader_of_old_representation_finishes_after_200_replacement(
    origin, proxy
) -> None:
    old_body = b"O" * 250_000
    configure_origin(
        origin,
        "/replace-while-reading",
        etag='"old"',
        body=old_body,
        lang="en",
        max_age=60,
    )
    url = proxy_url(proxy, "/replace-while-reading")
    # Cache the old representation; subsequent reads come straight from its
    # immutable, reference-counted blob.
    assert httpx.get(url, timeout=15).content == old_body

    new_body = b"N" * 150_000
    configure_origin(
        origin,
        "/replace-while-reading",
        etag='"new"',
        body=new_body,
        lang="en",
        max_age=60,
    )

    # Start a slow reader of the cached OLD blob. It opens the blob and holds
    # a reader ref for the whole transfer, reading well below full speed.
    read: dict = {"body": b"", "error": None}
    first_byte = threading.Event()
    done = threading.Event()

    def slow_old_reader() -> None:
        try:
            with httpx.stream("GET", url, timeout=30) as r:
                assert r.headers["X-Cache"] == "HIT"
                chunks = []
                for chunk in r.iter_bytes(8192):
                    chunks.append(chunk)
                    first_byte.set()
                    time.sleep(0.005)  # outlive the concurrent replacement
                read["body"] = b"".join(chunks)
        except Exception as exc:  # noqa: BLE001
            read["error"] = exc
        finally:
            done.set()

    t = threading.Thread(target=slow_old_reader)
    t.start()
    assert first_byte.wait(10)

    # While the old blob is being read, purge the cached entry and fetch the
    # new representation, which deactivates the old DB row and publishes a new
    # blob. The in-flight reader's ref keeps the old file alive on disk.
    httpx.post(
        f"http://127.0.0.1:{proxy.port}/admin/purge/replace-while-reading",
        timeout=10,
    )
    replacement = httpx.get(url, timeout=20)

    done.wait(35)
    t.join()

    assert read["error"] is None
    assert read["body"] == old_body
    assert replacement.content == new_body
    assert replacement.headers["ETag"] == '"new"'

    # After both finish, exactly one active (new) representation remains.
    entries = httpx.get(
        f"http://127.0.0.1:{proxy.port}/admin/entries/replace-while-reading",
        timeout=10,
    ).json()
    active = [row for row in entries["blob_rows"] if row["active"]]
    assert len(active) == 1
