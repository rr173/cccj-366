"""Admin purge, purge/fetch races, multi-process sharing and crash recovery."""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path

import httpx
import pytest

from .conftest import (
    ServerProcess,
    configure_origin,
    origin_hits,
    proxy_url,
    purge,
)


def test_purge_stops_new_hits_and_fetches_fresh(origin, proxy) -> None:
    body = b"purge-me" * 1000
    configure_origin(origin, "/p", etag='"1"', body=body, lang="en")
    url = proxy_url(proxy, "/p")
    assert httpx.get(url, timeout=10).content == body
    assert httpx.get(url, timeout=10).headers["X-Cache"] == "HIT"

    purge(proxy, "/p")
    r = httpx.get(url, timeout=15)
    assert r.status_code == 200
    assert r.content == body
    assert r.headers["X-Cache"] == "MISS"
    assert origin_hits(origin, "/p") == 2


def test_purge_racing_fetch_does_not_republish(origin, proxy, cache_dir) -> None:
    body = b"R" * 300_000
    configure_origin(
        origin,
        "/race",
        etag='"r1"',
        body=body,
        lang="en",
        chunk_pause=0.05,
    )
    url = proxy_url(proxy, "/race")

    result: dict = {}

    def reader() -> None:
        try:
            with httpx.stream("GET", url, timeout=30) as r:
                result["status"] = r.status_code
                result["body"] = b"".join(r.iter_bytes(65536))
        except Exception as exc:  # noqa: BLE001
            result["error"] = exc

    t = threading.Thread(target=reader)
    t.start()
    time.sleep(0.4)  # download is in flight
    purge(proxy, "/race")
    t.join(timeout=35)

    # The in-flight fetch must not have published a cache entry afterwards.
    r = httpx.get(url, timeout=20)
    assert r.headers["X-Cache"] == "MISS"
    assert r.content == body
    assert origin_hits(origin, "/race") == 2

    # No active blob row remains from the aborted first fetch.
    entries = httpx.get(
        f"http://127.0.0.1:{proxy.port}/admin/entries/race", timeout=10
    ).json()
    assert all(row["active"] == 1 for row in entries["blob_rows"])
    assert len(entries["blob_rows"]) == 1


def test_reader_in_progress_completes_after_purge(origin, proxy) -> None:
    body = b"K" * 200_000
    configure_origin(
        origin,
        "/purge-reading",
        etag='"k1"',
        body=body,
        lang="en",
    )
    url = proxy_url(proxy, "/purge-reading")
    assert httpx.get(url, timeout=15).content == body

    received: dict = {"body": b"", "error": None}
    done = threading.Event()

    def slow_reader() -> None:
        try:
            with httpx.stream("GET", url, timeout=30) as r:
                chunks = []
                for chunk in r.iter_bytes(4096):
                    chunks.append(chunk)
                    time.sleep(0.005)
                received["body"] = b"".join(chunks)
        except Exception as exc:  # noqa: BLE001
            received["error"] = exc
        finally:
            done.set()

    t = threading.Thread(target=slow_reader)
    t.start()
    time.sleep(0.3)
    purge(proxy, "/purge-reading")
    done.wait(timeout=35)
    assert received["error"] is None
    assert received["body"] == body


def test_two_processes_share_cache_and_coalesce(origin, proxy_pair) -> None:
    first, second = proxy_pair
    body = b"M" * 250_000
    configure_origin(
        origin,
        "/multi",
        etag='"m1"',
        body=body,
        lang="en",
        chunk_pause=0.05,
    )

    results: dict[str, object] = {}
    errors: list[Exception] = []

    def hit(server: ServerProcess, name: str) -> None:
        try:
            with httpx.stream(
                "GET", proxy_url(server, "/multi"), timeout=40
            ) as r:
                results[name] = (r.status_code, b"".join(r.iter_bytes(65536)))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=hit, args=(first, "a"))
    t2 = threading.Thread(target=hit, args=(second, "b"))
    t1.start()
    time.sleep(0.2)
    t2.start()
    t1.join(timeout=45)
    t2.join(timeout=45)

    assert not errors
    assert results["a"] == (200, body)
    assert results["b"] == (200, body)
    # Only one process actually went back to the origin.
    assert origin_hits(origin, "/multi") == 1

    # And the published blob is a plain hit on the other process too.
    r = httpx.get(proxy_url(second, "/multi"), timeout=15)
    assert r.headers["X-Cache"] == "HIT"
    assert r.content == body


def test_sigkill_does_not_remove_file_another_process_reads(
    origin, proxy_pair, cache_dir
) -> None:
    first, second = proxy_pair
    body = b"P" * 200_000
    configure_origin(origin, "/kill", etag='"k"', body=body, lang="en")
    url_first = proxy_url(first, "/kill")
    assert httpx.get(url_first, timeout=15).content == body

    # Start a slow streaming read on the second process.
    got: dict = {"body": b"", "error": None}
    done = threading.Event()

    def slow() -> None:
        try:
            with httpx.stream(
                "GET", proxy_url(second, "/kill"), timeout=40
            ) as r:
                chunks = []
                for chunk in r.iter_bytes(4096):
                    chunks.append(chunk)
                    time.sleep(0.01)
                got["body"] = b"".join(chunks)
        except Exception as exc:  # noqa: BLE001
            got["error"] = exc
        finally:
            done.set()

    t = threading.Thread(target=slow)
    t.start()
    time.sleep(0.4)
    # Hard-kill the first process while the second is mid-read.
    first.kill()
    done.wait(timeout=45)
    assert got["error"] is None
    assert got["body"] == body
    second.stop()


def test_restart_cleans_orphan_temp_and_keeps_published_blobs(
    origin, cache_dir
) -> None:
    # First process publishes a complete cache entry.
    from .conftest import _start_proxy

    server = _start_proxy(cache_dir, origin.port)
    body = b"survive-restart" * 5000
    configure_origin(origin, "/keep", etag='"k1"', body=body, lang="en")
    assert httpx.get(proxy_url(server, "/keep"), timeout=15).content == body
    # Synchronization barrier: a second HIT proves the metadata transaction
    # has fully committed and the process is idle before the hard kill. A
    # SIGKILL inside the (microsecond) commit/fsync window of the very first
    # write is legitimately allowed to lose that write; once a HIT is served
    # the representation is durably published.
    barrier = httpx.get(proxy_url(server, "/keep"), timeout=15)
    assert barrier.headers["X-Cache"] == "HIT"

    # Plant an orphaned temp download as if a process had been killed.
    tmp = cache_dir / "tmp"
    orphan = "deadbeef" * 4
    (tmp / f"{orphan}.spool").write_bytes(b"half" * 1000)
    (tmp / f"{orphan}.lock").write_text("")
    (tmp / f"{orphan}.meta.json").write_text(
        '{"path": "/x", "headers_written": false}'
    )
    server.kill()

    restarted = _start_proxy(cache_dir, origin.port)
    try:
        # Orphan artifacts are reaped at startup.
        time.sleep(0.5)
        remaining = list(tmp.iterdir())
        assert not any(orphan in n.name for n in remaining)

        # The previously published representation is still usable.
        r = httpx.get(proxy_url(restarted, "/keep"), timeout=15)
        assert r.status_code == 200
        assert r.content == body
        assert r.headers["X-Cache"] == "HIT"
        assert origin_hits(origin, "/keep") == 1
    finally:
        restarted.stop()


def test_unreferenced_old_blob_is_actually_deleted(origin, proxy, cache_dir):
    body1 = b"version-one" * 3000
    configure_origin(origin, "/ver", etag='"1"', body=body1, lang="en")
    httpx.get(proxy_url(proxy, "/ver"), timeout=10)

    blobs_before = {p.name for p in (cache_dir / "blobs").iterdir()}
    assert len(blobs_before) == 1

    body2 = b"version-two" * 3000
    configure_origin(origin, "/ver", etag='"2"', body=body2, lang="en")
    purge(proxy, "/ver")
    r = httpx.get(proxy_url(proxy, "/ver"), timeout=10)
    assert r.content == body2

    # GC runs as part of publishing; the unreferenced old blob is gone.
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        blobs_after = {p.name for p in (cache_dir / "blobs").iterdir()}
        if blobs_before.isdisjoint(blobs_after):
            break
        time.sleep(0.2)
    blobs_after = {p.name for p in (cache_dir / "blobs").iterdir()}
    assert blobs_before.isdisjoint(blobs_after)
    assert len(blobs_after) == 1
