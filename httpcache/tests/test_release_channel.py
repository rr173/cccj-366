"""End-to-end HTTP tests for the offline release channel.

Every test runs real uvicorn processes (origin + one or two cache proxies
sharing a directory) and drives the channel exclusively through HTTP, so the
behaviour under test is exactly what an operator sees.
"""
from __future__ import annotations

import base64
import hashlib
import threading
import time
from pathlib import Path

import httpx
import pytest

from .release_helpers import (
    Server,
    close_session,
    configure_origin_file,
    make_payload,
    open_session,
    origin_hits,
    publish,
    pickup,
    quota,
    start_origin,
    start_proxy,
    stream_pickup,
)


@pytest.fixture
def origin():
    server = start_origin()
    try:
        yield server
    finally:
        # Release any armed streaming barrier so a blocked GET cannot delay
        # (or deadlock) process shutdown.
        try:
            httpx.post(
                f"http://127.0.0.1:{server.port}/control/reset", timeout=5
            )
        except Exception:  # noqa: BLE001
            pass
        server.stop()


@pytest.fixture
def cache_dir(tmp_path: Path) -> Path:
    d = tmp_path / "cache"
    d.mkdir()
    return d


@pytest.fixture
def proxy(origin: Server, cache_dir: Path) -> Server:
    server = start_proxy(cache_dir, origin.port)
    yield server
    server.stop()


# ============================================ happy path: prepare + cutover
def test_publish_validates_manifest_and_switches_current_version(
    origin, proxy
) -> None:
    body_a = b"alpha-bytes" * 500
    body_b = b"beta-bytes" * 700
    sha_a = configure_origin_file(origin.port, "/dist/a.bin", body_a)
    sha_b = configure_origin_file(origin.port, "/dist/b.bin", body_b)

    payload = make_payload(
        "rel-1",
        None,
        [("a.bin", "/dist/a.bin", body_a), ("b.bin", "/dist/b.bin", body_b)],
    )
    r = publish(proxy.port, payload)
    assert r.status_code == 200, r.text
    info = r.json()
    assert info["seq"] == 1
    assert info["replayed"] is False
    assert {f["name"] for f in info["files"]} == {"a.bin", "b.bin"}

    # Opening a session pins the current version and returns its manifest.
    s = open_session(proxy.port).json()
    assert s["seq"] == 1
    assert {f["name"] for f in s["manifest"]} == {"a.bin", "b.bin"}
    sid = s["session_id"]

    r1, got_a = stream_pickup(proxy.port, sid, "a.bin")
    assert r1.status_code == 200
    assert got_a == body_a
    assert r1.headers["ETag"] == f'"{sha_a}"'
    r2 = pickup(proxy.port, sid, "b.bin")
    assert r2.content == body_b
    assert r2.headers["X-Release-Seq"] == "1"


def test_duplicate_content_is_deduplicated_and_charged_once(
    origin, proxy
) -> None:
    shared = b"shared-content" * 1000
    unique = b"unique-content" * 500
    configure_origin_file(origin.port, "/dist/shared", shared)
    configure_origin_file(origin.port, "/dist/unique", unique)

    payload = make_payload(
        "rel-dedup",
        None,
        [
            ("one.logical", "/dist/shared", shared),
            ("two.logical", "/dist/shared", shared),  # same content, new name
            ("three.logical", "/dist/unique", unique),
        ],
    )
    assert publish(proxy.port, payload).status_code == 200

    q = quota(proxy.port)
    assert q["used"] == len(shared) + len(unique)
    assert q["limit"] >= q["used"]

    # Both logical names resolve and deliver identical bytes.
    sid = open_session(proxy.port).json()["session_id"]
    assert pickup(proxy.port, sid, "one.logical").content == shared
    assert pickup(proxy.port, sid, "two.logical").content == shared
    assert pickup(proxy.port, sid, "three.logical").content == unique


# ============================================ failures never touch live data
def test_checksum_mismatch_fails_and_keeps_live_version(origin, proxy) -> None:
    good = b"good-body" * 300
    bad = b"bad-body" * 300
    configure_origin_file(origin.port, "/dist/good", good)
    configure_origin_file(origin.port, "/dist/bad", bad)

    first = make_payload("rel-live", None, [("good", "/dist/good", good)])
    assert publish(proxy.port, first).json()["seq"] == 1

    # Lie about the checksum of the second file.
    import hashlib

    wrong_payload = make_payload(
        "rel-bad",
        1,
        [("good", "/dist/good", good), ("bad", "/dist/bad", bad)],
    )
    wrong_payload["files"][1]["sha256"] = "f" * 64
    r = publish(proxy.port, wrong_payload)
    assert r.status_code == 502
    assert "sha256 mismatch" in r.text

    # Live version is still seq 1 and fully installable.
    sid = open_session(proxy.port).json()["session_id"]
    assert open_session(proxy.port).json()["seq"] == 1
    assert pickup(proxy.port, sid, "good").content == good
    # The bad body was not kept as a blob.
    q = quota(proxy.port)
    assert q["used"] == len(good)


def test_size_mismatch_and_origin_failure_leave_live_version_untouched(
    origin, proxy
) -> None:
    body = b"stable" * 200
    configure_origin_file(origin.port, "/dist/stable", body)
    assert publish(
        proxy.port, make_payload("rel-stable", None,
                                 [("stable", "/dist/stable", body)])
    ).json()["seq"] == 1

    # Origin path 404 -> pickup failure during preparation.
    missing = make_payload(
        "rel-missing", 1, [("stable", "/dist/stable", body)]
    )
    missing["files"].append(
        {
            "name": "ghost",
            "origin_path": "/dist/does-not-exist",
            "size": 10,
            "sha256": "a" * 64,
        }
    )
    r = publish(proxy.port, missing)
    assert r.status_code == 502

    # Advertised size larger than the actual origin body.
    oversized = make_payload(
        "rel-size", 1, [("stable", "/dist/stable", body)]
    )
    oversized["files"].append(
        {
            "name": "big",
            "origin_path": "/dist/stable",
            "size": len(body) + 999,
            "sha256": "b" * 64,
        }
    )
    r = publish(proxy.port, oversized)
    assert r.status_code == 502

    assert open_session(proxy.port).json()["seq"] == 1
    assert quota(proxy.port)["used"] == len(body)


def test_stale_expected_current_rejects_cutover(origin, proxy) -> None:
    body1 = b"version-one" * 100
    body2 = b"version-two" * 100
    configure_origin_file(origin.port, "/dist/v1", body1)
    configure_origin_file(origin.port, "/dist/v2", body2)

    assert publish(
        proxy.port, make_payload("r1", None, [("f", "/dist/v1", body1)])
    ).json()["seq"] == 1
    assert publish(
        proxy.port, make_payload("r2", 1, [("f", "/dist/v2", body2)])
    ).json()["seq"] == 2

    # A request still assuming seq 1 must fail even though files validate.
    stale = make_payload("r3", 1, [("f", "/dist/v2", body2)])
    r = publish(proxy.port, stale)
    assert r.status_code == 409
    assert "current version" in r.text
    assert open_session(proxy.port).json()["seq"] == 2


# ========================================================= idempotency rules
def test_release_id_is_bound_to_one_request_payload(origin, proxy) -> None:
    body1 = b"payload-one" * 50
    body2 = b"payload-two" * 50
    configure_origin_file(origin.port, "/dist/p1", body1)
    configure_origin_file(origin.port, "/dist/p2", body2)

    assert publish(
        proxy.port, make_payload("bound", None, [("f", "/dist/p1", body1)])
    ).status_code == 200

    different = make_payload("bound", 1, [("f", "/dist/p2", body2)])
    r = publish(proxy.port, different)
    assert r.status_code == 409
    assert "different request payload" in r.text


def test_successful_request_replays_original_result_after_newer_version(
    origin, proxy
) -> None:
    body1 = b"first-release" * 80
    body2 = b"second-release" * 80
    configure_origin_file(origin.port, "/dist/one", body1)
    configure_origin_file(origin.port, "/dist/two", body2)

    first_payload = make_payload(
        "replay", None, [("f", "/dist/one", body1)]
    )
    first = publish(proxy.port, first_payload)
    assert first.json()["seq"] == 1
    assert first.json()["replayed"] is False

    publish(
        proxy.port, make_payload("newer", 1, [("f", "/dist/two", body2)])
    )
    assert open_session(proxy.port).json()["seq"] == 2

    # Re-sending the original, already successful request returns the
    # original result (seq 1), not the current version and not an error.
    replay = publish(proxy.port, first_payload)
    assert replay.status_code == 200
    assert replay.json()["seq"] == 1
    assert replay.json()["replayed"] is True
    assert replay.json()["files"][0]["sha256"] == first.json()["files"][0][
        "sha256"
    ]


def test_failed_request_can_retry_when_preconditions_hold(origin, proxy):
    body = b"retry-body" * 200
    configure_origin_file(origin.port, "/dist/retry", body)

    payload = make_payload(
        "retry-id", None, [("f", "/dist/missing-at-first", body)]
    )
    first = publish(proxy.port, payload)
    assert first.status_code == 502

    # Now make the origin path actually serve the expected bytes, then
    # re-send the identical request.
    httpx.put(
        f"http://127.0.0.1:{origin.port}/control/resource/dist/missing-at-first",
        json={
            "lang": "*",
            "etag": '"r"',
            "body_b64": base64.b64encode(body).decode(),
            "vary_on_language": False,
        },
        timeout=15,
    ).raise_for_status()

    second = publish(proxy.port, payload)
    assert second.status_code == 200, second.text
    assert second.json()["seq"] == 1
    assert second.json()["replayed"] is False


def test_duplicate_manifest_name_rejected(origin, proxy) -> None:
    body = b"x" * 10
    configure_origin_file(origin.port, "/d/x", body)
    payload = make_payload(
        "dup", None, [("same", "/d/x", body), ("same", "/d/x", body)]
    )
    r = publish(proxy.port, payload)
    assert r.status_code == 422
    assert "duplicate logical file name" in r.text


def test_malformed_requests_are_rejected_without_touching_live_version(
    origin, proxy
) -> None:
    body = b"live" * 100
    configure_origin_file(origin.port, "/d/l", body)
    assert publish(
        proxy.port, make_payload("live", None, [("f", "/d/l", body)])
    ).json()["seq"] == 1

    base = f"http://127.0.0.1:{proxy.port}/release/publish"

    # Unsafe release_id (path traversal).
    r = httpx.post(
        base,
        json={
            "release_id": "../escape",
            "expected_current": 1,
            "files": [
                {
                    "name": "f",
                    "origin_path": "/d/l",
                    "size": len(body),
                    "sha256": hashlib.sha256(body).hexdigest(),
                }
            ],
        },
        timeout=15,
    )
    assert r.status_code == 422

    # Malformed sha256.
    bad = make_payload("ok-id", 1, [("f", "/d/l", body)])
    bad["files"][0]["sha256"] = "not-a-hash"
    assert publish(proxy.port, bad).status_code == 422

    # Relative origin_path.
    rel = make_payload("ok-id2", 1, [("f", "/d/l", body)])
    rel["files"][0]["origin_path"] = "relative/path"
    assert publish(proxy.port, rel).status_code == 422

    # Empty manifest and non-object body.
    assert publish(
        proxy.port, {"release_id": "empty", "expected_current": 1, "files": []}
    ).status_code == 422
    r = httpx.post(base, content="not json", headers={
        "Content-Type": "application/json"}, timeout=15)
    assert r.status_code == 400

    # Live version and quota remain exactly as they were.
    assert open_session(proxy.port).json()["seq"] == 1
    assert quota(proxy.port)["used"] == len(body)


def test_pickup_unknown_file_and_session_are_rejected(origin, proxy) -> None:
    body = b"manifest-only" * 50
    configure_origin_file(origin.port, "/d/m", body)
    publish(proxy.port, make_payload("m", None, [("f", "/d/m", body)]))
    sid = open_session(proxy.port).json()["session_id"]

    assert pickup(proxy.port, sid, "not-in-manifest").status_code == 404
    assert pickup(proxy.port, "deadbeefsession", "f").status_code == 404


# =============================================== sessions: pinning and expiry
def test_new_sessions_see_new_version_old_sessions_keep_old(origin, proxy):
    body1 = b"v1-bytes" * 400
    body2 = b"v2-bytes" * 400
    configure_origin_file(origin.port, "/d/1", body1)
    configure_origin_file(origin.port, "/d/2", body2)

    publish(proxy.port, make_payload("v1", None, [("f", "/d/1", body1)]))
    old = open_session(proxy.port).json()
    assert old["seq"] == 1

    publish(proxy.port, make_payload("v2", 1, [("f", "/d/2", body2)]))
    fresh = open_session(proxy.port).json()
    assert fresh["seq"] == 2

    # Old session keeps reading the old version; new session the new one.
    assert pickup(proxy.port, old["session_id"], "f").content == body1
    assert pickup(proxy.port, fresh["session_id"], "f").content == body2
    assert (
        pickup(proxy.port, old["session_id"], "f").headers[
            "X-Release-Seq"
        ]
        == "1"
    )


def test_closed_session_rejects_new_pickups_but_completes_stream(
    origin, proxy
):
    body = b"close-me" * 5000
    configure_origin_file(origin.port, "/d/c", body)
    publish(proxy.port, make_payload("c", None, [("f", "/d/c", body)]))
    sid = open_session(proxy.port).json()["session_id"]

    got: dict = {}
    done = threading.Event()

    def slow_download() -> None:
        try:
            r, data = stream_pickup(proxy.port, sid, "f", chunk_size=2048)
            got["status"] = r.status_code
            got["body"] = data
        except Exception as exc:  # noqa: BLE001
            got["error"] = exc
        finally:
            done.set()

    t = threading.Thread(target=slow_download)
    t.start()
    time.sleep(0.4)
    assert close_session(proxy.port, sid).status_code == 200
    done.wait(timeout=30)

    assert got.get("error") is None
    assert got["status"] == 200
    assert got["body"] == body  # started download completes

    # New pickups are refused immediately.
    r = pickup(proxy.port, sid, "f")
    assert r.status_code == 410


def test_expired_session_stops_accepting_pickups(origin, cache_dir):
    proxy = start_proxy(
        cache_dir, origin.port, RELEASE_SESSION_TTL_SECONDS=1
    )
    try:
        body = b"expire-me" * 300
        configure_origin_file(origin.port, "/d/e", body)
        publish(proxy.port, make_payload("e", None, [("f", "/d/e", body)]))
        sid = open_session(proxy.port).json()["session_id"]
        assert pickup(proxy.port, sid, "f").status_code == 200

        time.sleep(1.6)  # beyond the TTL and the 1s sweep interval
        r = pickup(proxy.port, sid, "f")
        assert r.status_code == 410
    finally:
        proxy.stop()


def test_range_requests_support_chunked_resumable_download(origin, proxy):
    body = bytes((i * 13 + 1) % 256 for i in range(100_000))
    configure_origin_file(origin.port, "/d/big", body)
    publish(proxy.port, make_payload("big", None, [("big", "/d/big", body)]))
    sid = open_session(proxy.port).json()["session_id"]

    r1 = pickup(proxy.port, sid, "big", range_header="bytes=0-9999")
    assert r1.status_code == 206
    assert r1.headers["Content-Range"] == f"bytes 0-9999/{len(body)}"
    assert r1.content == body[:10000]

    r2 = pickup(
        proxy.port, sid, "big", range_header=f"bytes=10000-{len(body)-1}"
    )
    assert r2.status_code == 206
    assert r1.content + r2.content == body

    bad = pickup(proxy.port, sid, "big", range_header="bytes=999999-")
    assert bad.status_code == 416


# ============================================================ quota accounting
def test_quota_rejects_oversized_release_and_charges_unfinished_spool(
    origin, cache_dir
):
    proxy = start_proxy(
        cache_dir, origin.port, RELEASE_BODY_LIMIT_BYTES=10_000
    )
    try:
        small = b"s" * 4_000
        big = b"z" * 8_000
        configure_origin_file(origin.port, "/d/small", small)
        configure_origin_file(origin.port, "/d/big", big)

        ok = make_payload(
            "fits", None, [("small", "/d/small", small)]
        )
        assert publish(proxy.port, ok).status_code == 200
        assert quota(proxy.port)["used"] == 4_000

        # Needs 8_000 more with only 6_000 free: reservation rejected before
        # any download starts, so the live version and quota are untouched.
        too_big = make_payload(
            "nope", 1, [("big", "/d/big", big)]
        )
        r = publish(proxy.port, too_big)
        assert r.status_code == 507
        assert "quota exhausted" in r.text
        assert quota(proxy.port)["used"] == 4_000
        assert open_session(proxy.port).json()["seq"] == 1
    finally:
        proxy.stop()


def test_old_version_exclusive_bodies_reclaimed_after_sessions_close(
    origin, proxy
):
    body1 = b"old-version" * 1_000
    body2 = b"new-version" * 1_000
    configure_origin_file(origin.port, "/d/old", body1)
    configure_origin_file(origin.port, "/d/new", body2)

    publish(proxy.port, make_payload("old", None, [("f", "/d/old", body1)]))
    sid_old = open_session(proxy.port).json()["session_id"]
    used_after_v1 = quota(proxy.port)["used"]
    assert used_after_v1 == len(body1)

    publish(proxy.port, make_payload("new", 1, [("f", "/d/new", body2)]))
    # Old session still open: both versions' exclusive bodies count.
    assert quota(proxy.port)["used"] == len(body1) + len(body2)

    close_session(proxy.port, sid_old)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if quota(proxy.port)["used"] == len(body2):
            break
        time.sleep(0.2)
    assert quota(proxy.port)["used"] == len(body2)

    # New session naturally serves only the current version.
    sid_new = open_session(proxy.port).json()["session_id"]
    assert pickup(proxy.port, sid_new, "f").content == body2


# =============================================================== isolation
def test_install_never_contacts_origin_and_survives_origin_disconnect(
    origin, proxy
):
    body = b"offline-ready" * 2_000
    configure_origin_file(origin.port, "/d/off", body)
    publish(proxy.port, make_payload("off", None, [("f", "/d/off", body)]))
    sid = open_session(proxy.port).json()["session_id"]

    hits_before = origin_hits(origin.port, "/d/off")
    # Disconnect the origin completely: kill its process.
    origin.kill()

    r = pickup(proxy.port, sid, "f")
    assert r.status_code == 200
    assert r.content == body
    # The publish preparation was the only origin contact; the install itself
    # is served entirely from local release storage.
    assert hits_before == 1

    # Ordinary cache path fails without the origin (no stale fallback),
    # proving the two channels are independent. Connect timeouts against a
    # killed peer can take a while, hence the generous client timeout.
    cache_r = httpx.get(
        f"http://127.0.0.1:{proxy.port}/cache/anything", timeout=60
    )
    assert cache_r.status_code == 502


def test_purge_and_origin_replacement_do_not_affect_install(origin, proxy):
    body = b"immune" * 2_000
    configure_origin_file(origin.port, "/d/imm", body)
    # Also warm the ordinary cache so a purge has something to do.
    cache_url = f"http://127.0.0.1:{proxy.port}/cache/d/imm"
    assert httpx.get(cache_url, timeout=15).content == body

    publish(
        proxy.port, make_payload("imm", None, [("f", "/d/imm", body)])
    )
    sid = open_session(proxy.port).json()["session_id"]

    # Purge ordinary cache entries and replace the origin file underneath us.
    httpx.post(
        f"http://127.0.0.1:{proxy.port}/admin/purge/d/imm", timeout=10
    ).raise_for_status()
    configure_origin_file(
        origin.port, "/d/imm", b"TOTALLY DIFFERENT" * 100, etag='"new"'
    )

    assert pickup(proxy.port, sid, "f").content == body
    assert origin_hits(origin.port, "/d/imm") >= 2  # publish + cache warm


# ========================================================= multi-process / crash
def test_two_processes_share_versions_and_quota(origin, cache_dir):
    first = start_proxy(cache_dir, origin.port)
    second = start_proxy(cache_dir, origin.port)
    try:
        body = b"multi-process" * 1_000
        configure_origin_file(origin.port, "/d/m", body)
        publish(
            first.port, make_payload("mp", None, [("f", "/d/m", body)])
        )

        # The second process sees the committed version and can open sessions.
        s = open_session(second.port).json()
        assert s["seq"] == 1
        assert pickup(second.port, s["session_id"], "f").content == body
        assert quota(second.port)["used"] == len(body)

        # A cut-over prepared through process B is visible to A as well.
        body2 = b"second-cut" * 1_000
        configure_origin_file(origin.port, "/d/m2", body2)
        publish(
            second.port, make_payload("mp2", 1, [("f", "/d/m2", body2)])
        )
        assert open_session(first.port).json()["seq"] == 2
    finally:
        first.stop()
        second.stop()


def test_sigkill_during_preparation_is_reclaimed_and_retriable(
    origin, cache_dir
):
    body = b"crash-recovery" * 5_000
    configure_origin_file(origin.port, "/d/k", body)
    # Deterministic barrier so the preparation is blocked mid-body when we
    # hard-kill the proxy process.
    base = f"http://127.0.0.1:{origin.port}"
    httpx.post(f"{base}/control/gate-arm/d/k", timeout=10).raise_for_status()
    victim = start_proxy(cache_dir, origin.port, RELEASE_CHUNK_SIZE=8192)
    payload = make_payload("crash", None, [("f", "/d/k", body)])

    result: dict = {}

    def slow_publish() -> None:
        try:
            result["resp"] = publish(victim.port, payload)
        except Exception as exc:  # noqa: BLE001
            result["error"] = exc

    t = threading.Thread(target=slow_publish)
    t.start()

    # Wait until the in-progress download file is provably partial.
    spool_dir = cache_dir / "release" / "spools"

    def _partial_temp_size() -> int | None:
        for p in spool_dir.glob("*.tmp.*"):
            size = p.stat().st_size
            if 0 < size < len(body):
                return size
        return None

    wait_deadline = time.monotonic() + 10
    size = -1
    while time.monotonic() < wait_deadline:
        size = _partial_temp_size() or -1
        if size > 0:
            break
        time.sleep(0.01)
    assert 0 < size < len(body), f"preparation not mid-flight: {size}"

    victim.kill()
    t.join(timeout=30)
    # Unblock the origin so its (now clientless) stream can wind down.
    httpx.post(f"{base}/control/gate-release/d/k", timeout=10)

    release_dir = cache_dir / "release"
    assert list((release_dir / "spools").glob("*"))

    survivor = start_proxy(cache_dir, origin.port)
    try:
        # Startup recovery reclaims every orphaned preparation artifact.
        def _spool_entries() -> list:
            return [
                p
                for p in (release_dir / "spools").glob("*")
                if p.is_file()
            ]

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and _spool_entries():
            time.sleep(0.2)
        assert not _spool_entries()
        assert quota(survivor.port)["used"] == 0

        # The same request can now be retried successfully.
        r = publish(survivor.port, payload)
        assert r.status_code == 200, r.text
        assert r.json()["seq"] == 1
        sid = open_session(survivor.port).json()["session_id"]
        assert pickup(survivor.port, sid, "f").content == body
    finally:
        survivor.stop()


def test_sigkill_after_cutover_keeps_version_and_sessions_usable(
    origin, cache_dir
):
    first = start_proxy(cache_dir, origin.port)
    body = b"durable" * 1_500
    configure_origin_file(origin.port, "/d/d", body)
    publish(first.port, make_payload("d", None, [("f", "/d/d", body)]))
    sid = open_session(first.port).json()["session_id"]
    first.kill()

    restarted = start_proxy(cache_dir, origin.port)
    try:
        # The session row and the pinned version survived the hard kill.
        r = pickup(restarted.port, sid, "f")
        assert r.status_code == 200
        assert r.content == body
        assert open_session(restarted.port).json()["seq"] == 1
    finally:
        restarted.stop()


def test_large_file_streams_in_chunks_over_real_http(origin, proxy):
    body = bytes((i * 31 + 7) % 256 for i in range(700_000))
    configure_origin_file(origin.port, "/d/large", body)
    publish(
        proxy.port, make_payload("large", None, [("large", "/d/large", body)])
    )
    sid = open_session(proxy.port).json()["session_id"]

    r, got = stream_pickup(proxy.port, sid, "large", chunk_size=16_384)
    assert r.status_code == 200
    assert got == body
    assert int(r.headers["Content-Length"]) == len(body)


def test_quota_is_not_promised_twice_across_processes(origin, cache_dir):
    """Two processes racing for the last free bytes: at most one wins."""
    first = start_proxy(
        cache_dir, origin.port,
        RELEASE_BODY_LIMIT_BYTES=100_000, RELEASE_CHUNK_SIZE=8192,
    )
    second = start_proxy(
        cache_dir, origin.port,
        RELEASE_BODY_LIMIT_BYTES=100_000, RELEASE_CHUNK_SIZE=8192,
    )
    try:
        body1 = b"1" * 60_000
        body2 = b"2" * 60_000
        configure_origin_file(origin.port, "/d/one", body1)
        configure_origin_file(origin.port, "/d/two", body2)
        # Deterministic barrier: the origin blocks /d/one after its first
        # chunk until the test explicitly releases it.
        base = f"http://127.0.0.1:{origin.port}"
        httpx.post(f"{base}/control/gate-arm/d/one", timeout=10).raise_for_status()

        outcomes: dict[str, object] = {}

        def publish_on(port: int, key: str, rid: str, path: str, body):
            outcomes[key] = publish(
                port, make_payload(rid, None, [("f", path, body)])
            )

        t1 = threading.Thread(
            target=publish_on,
            args=(first.port, "a", "race-a", "/d/one", body1),
        )
        t1.start()

        # Wait until A's download is provably blocked mid-body.
        spool_dir = cache_dir / "release" / "spools"

        def _partial_temp_size() -> int | None:
            for p in spool_dir.glob("*.tmp.*"):
                size = p.stat().st_size
                if 0 < size < len(body1):
                    return size
            return None

        deadline = time.monotonic() + 10
        size = -1
        while time.monotonic() < deadline:
            size = _partial_temp_size() or -1
            if size > 0:
                break
            time.sleep(0.01)
        assert 0 < size < len(body1), f"preparation not in flight: {size}"
        assert quota(second.port)["used"] == 60_000

        # B sees 60 000 of the 100 000 budget already promised; its 60 000
        # body cannot fit and must be refused before it downloads anything.
        r_b = publish(
            second.port,
            make_payload("race-b", None, [("f", "/d/two", body2)]),
        )
        assert r_b.status_code == 507, r_b.text

        # Release the blocked origin stream; A now finishes and publishes.
        httpx.post(
            f"{base}/control/gate-release/d/one", timeout=10
        ).raise_for_status()
        t1.join(timeout=40)

        r_a = outcomes["a"]
        assert r_a.status_code == 200, r_a.text
        # Only one body is ever charged; the rejected request promised nothing
        # and did not grow the used budget beyond A's reservation.
        assert quota(first.port)["used"] == 60_000
        assert not (cache_dir / "release" / "blobs" /
                    hashlib.sha256(body2).hexdigest()).exists()
    finally:
        first.stop()
        second.stop()


def test_concurrent_identical_publish_requests_bind_to_one_release(
    origin, proxy
):
    body = b"concurrent" * 500
    configure_origin_file(origin.port, "/d/c", body)
    payload = make_payload("once", None, [("f", "/d/c", body)])

    responses: list = []

    def call() -> None:
        responses.append(publish(proxy.port, payload))

    threads = [threading.Thread(target=call) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=40)

    assert len(responses) == 4
    assert all(r.status_code == 200 for r in responses)
    seqs = {r.json()["seq"] for r in responses}
    assert seqs == {1}  # exactly one version was ever created
    # One body, one charge.
    assert quota(proxy.port)["used"] == len(body)
