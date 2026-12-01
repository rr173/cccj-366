"""End-to-end tests for the shared egress scheduler.

Two cache-proxy web processes share one CACHE_DIR (and therefore one egress
budget); the origin and all clients are real TCP/HTTP. Bodies are generated
at runtime. The tests drive ordinary cache downloads and offline install
pickups concurrently and verify, through the shared admin endpoint:

* the per-period total never exceeds the configured budget (beyond one
  indivisible chunk of overshoot),
* busy classes each receive their configured share, an idle class's share
  is borrowed, and a returning class recovers its share by the next period,
* one install session is one scheduling slot no matter how many concurrent
  pickups (or processes) it uses, and all of its responses still progress,
* killing one web process releases its slots and the survivors keep
  streaming with the existing transport-failure semantics.
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path

import httpx
import pytest

from .conftest import configure_origin, origin_hits
from .release_helpers import (
    Server,
    configure_origin_file,
    make_payload,
    open_session,
    publish,
    start_origin,
    start_proxy,
)

PERIOD = 0.5
BUDGET = 256 * 1024          # shared body bytes per period
SHARE = 0.5
ALLOT = BUDGET // 2          # per-class guaranteed share per period
CHUNK = 64 * 1024            # server read chunk (streams.READ_CHUNK)

EGRESS_ENV = {
    "EGRESS_LIMIT_ENABLED": "1",
    "EGRESS_PERIOD_SECONDS": str(PERIOD),
    "EGRESS_PERIOD_BYTES": str(BUDGET),
    "EGRESS_RELEASE_SHARE": str(SHARE),
}


def period_now() -> int:
    return int(time.time() // PERIOD)


def cache_url(server: Server, path: str) -> str:
    return f"http://127.0.0.1:{server.port}/cache{path}"


def pickup_url(server: Server, session_id: str, name: str) -> str:
    return (
        f"http://127.0.0.1:{server.port}"
        f"/release/sessions/{session_id}/files/{name}"
    )


def egress_state(server: Server) -> dict:
    r = httpx.get(
        f"http://127.0.0.1:{server.port}/admin/egress", timeout=10
    )
    r.raise_for_status()
    return r.json()


def wait_for(pred, timeout: float = 30.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if pred():
                return True
        except Exception:  # noqa: BLE001 - transient while servers settle
            pass
        time.sleep(interval)
    return False


def active_history(server: Server) -> list[dict]:
    """Finalized periods that charged at least one byte."""
    return [
        h
        for h in egress_state(server)["history"]
        if h["spent"]["cache"] or h["spent"]["release"]
    ]


class Reader:
    """A streaming GET on its own thread, recording bytes and timing."""

    def __init__(
        self,
        url: str,
        *,
        headers: dict | None = None,
        stop_after: int | None = None,
    ) -> None:
        self.url = url
        self.headers = headers or {}
        self.stop_after = stop_after
        self.body = bytearray()
        self.received = 0
        self.status: int | None = None
        self.error: Exception | None = None
        self.done = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self) -> None:
        try:
            with httpx.stream(
                "GET", self.url, headers=self.headers, timeout=60
            ) as r:
                self.status = r.status_code
                for chunk in r.iter_bytes(CHUNK):
                    self.body.extend(chunk)
                    self.received += len(chunk)
                    if self.stop_after and self.received >= self.stop_after:
                        break
        except Exception as exc:  # noqa: BLE001 - asserted by the test
            self.error = exc
        finally:
            self.done.set()


@pytest.fixture
def origin():
    server = start_origin()
    try:
        yield server
    finally:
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
def proxy_pair(origin, cache_dir):
    a = start_proxy(cache_dir, origin.port, **EGRESS_ENV)
    b = start_proxy(cache_dir, origin.port, **EGRESS_ENV)
    yield a, b
    a.stop()
    b.stop()


def _publish_release(
    proxy: Server, origin: Server, files: list[tuple[str, str, bytes]]
) -> None:
    for _name, opath, body in files:
        configure_origin_file(origin.port, opath, body)
    r = publish(proxy.port, make_payload("rel-1", None, files))
    assert r.status_code == 200, r.text


# ------------------------------------------------ total cap and class shares
def test_total_cap_and_class_shares(origin, proxy_pair, cache_dir) -> None:
    a, b = proxy_pair
    cache_body = os.urandom(768 * 1024)
    configure_origin(
        origin, "/big", etag='"big1"', body=cache_body, lang="*",
        vary_on_language=False, max_age=300,
    )
    rel_body = os.urandom(768 * 1024)
    _publish_release(a, origin, [("pkg.bin", "/dist/pkg.bin", rel_body)])
    s1 = open_session(a.port).json()["session_id"]
    s2 = open_session(b.port).json()["session_id"]

    readers = [
        Reader(cache_url(a, "/big")),   # coalesced miss on process A
        Reader(cache_url(b, "/big")),   # joins the same fetch on process B
        Reader(pickup_url(a, s1, "pkg.bin")),
        Reader(pickup_url(b, s2, "pkg.bin")),
    ]
    for r in readers:
        r.start()
    for r in readers:
        assert r.done.wait(90), "download did not finish"
    for r in readers:
        assert r.error is None
        assert r.status == 200
    assert bytes(readers[0].body) == cache_body
    assert bytes(readers[1].body) == cache_body
    assert bytes(readers[2].body) == rel_body
    assert bytes(readers[3].body) == rel_body

    # The two cache responses coalesced into one origin fetch, yet each
    # response is charged separately for the bytes it delivered.
    assert origin_hits(origin, "/big") == 1

    # Wait until the last active period has been finalized into history.
    last = period_now()
    assert wait_for(
        lambda: any(h["period"] >= last for h in active_history(a)),
        timeout=10,
    )
    hist = active_history(a)
    both = [
        h for h in hist
        if h["spent"]["cache"] > 0 and h["spent"]["release"] > 0
    ]
    assert len(both) >= 4, f"too few busy periods: {hist}"

    for h in hist:
        total = h["spent"]["cache"] + h["spent"]["release"]
        # Hard per-period cap, plus at most one indivisible chunk.
        assert total <= BUDGET + CHUNK, h

    # Charged bytes equal delivered bytes exactly, per class.
    sum_cache = sum(h["spent"]["cache"] for h in hist)
    sum_release = sum(h["spent"]["release"] for h in hist)
    assert sum_cache == 2 * len(cache_body)
    assert sum_release == 2 * len(rel_body)

    # While both classes were busy the link stayed work-conserving and each
    # class received a usable share of every busy window.
    total_busy = sum(h["spent"]["cache"] + h["spent"]["release"] for h in both)
    cache_busy = sum(h["spent"]["cache"] for h in both)
    assert total_busy >= 0.85 * BUDGET * len(both)
    assert 0.30 * total_busy <= cache_busy <= 0.70 * total_busy


# ------------------------------------- borrow an idle share, recover on return
def test_borrow_idle_share_and_recovery(origin, proxy_pair, cache_dir) -> None:
    a, b = proxy_pair
    cache_body = os.urandom(2 * 1024 * 1024)
    configure_origin(
        origin, "/huge", etag='"h1"', body=cache_body, lang="*",
        vary_on_language=False, max_age=300,
    )
    rel_body = os.urandom(768 * 1024)
    _publish_release(a, origin, [("app.bin", "/dist/app.bin", rel_body)])
    sid = open_session(b.port).json()["session_id"]

    def cache_only_periods() -> int:
        return sum(
            1
            for h in active_history(a)
            if h["spent"]["release"] == 0
            and h["spent"]["cache"] >= 0.75 * BUDGET
        )

    # Phase 1: the cache class alone borrows the install share and fills
    # the link (well above its own 50% allotment).
    c1 = Reader(cache_url(a, "/huge"))
    c1.start()
    assert wait_for(lambda: cache_only_periods() >= 3, timeout=30)

    # Phase 2: install demand arrives; by the next period it must be back
    # to its guaranteed share while the cache keeps its own.
    r1 = Reader(pickup_url(b, sid, "app.bin"))
    r1.start()
    assert r1.done.wait(90)
    assert r1.error is None
    assert bytes(r1.body) == rel_body
    assert c1.done.wait(90)
    assert c1.error is None
    assert bytes(c1.body) == cache_body

    last = period_now()
    assert wait_for(
        lambda: any(h["period"] >= last for h in active_history(a)),
        timeout=10,
    )
    hist = active_history(a)
    for h in hist:
        total = h["spent"]["cache"] + h["spent"]["release"]
        assert total <= BUDGET + CHUNK, h

    release_periods = [h for h in hist if h["spent"]["release"] > 0]
    assert release_periods, hist
    p0 = release_periods[0]["period"]
    recovered = [
        h for h in release_periods[1:] if h["period"] >= p0 + 1
    ]
    assert recovered, hist
    # From the very next period on, the install class gets its share back.
    assert recovered[0]["spent"]["release"] >= ALLOT - CHUNK, recovered[0]
    # And the cache class still gets its own share in the same period.
    assert recovered[0]["spent"]["cache"] >= ALLOT - CHUNK, recovered[0]

    # Phase 3: after the install download ended, the cache class borrows
    # the idle share again.
    last_release = release_periods[-1]["period"]
    tail = [
        h for h in hist
        if h["period"] > last_release and h["spent"]["release"] == 0
    ]
    assert any(h["spent"]["cache"] >= 0.75 * BUDGET for h in tail), tail


# ------------------------- one session = one slot; all its responses progress
def test_session_is_one_slot_and_its_requests_progress(
    origin, proxy_pair, cache_dir
) -> None:
    a, b = proxy_pair
    f_body = os.urandom(768 * 1024)
    g_body = os.urandom(384 * 1024)
    _publish_release(
        a,
        origin,
        [("f.bin", "/dist/f.bin", f_body), ("g.bin", "/dist/g.bin", g_body)],
    )
    s1 = open_session(a.port).json()["session_id"]
    s2 = open_session(b.port).json()["session_id"]

    half = len(f_body) // 2
    # Session S1 issues three concurrent pickups across both web processes
    # (two Range halves of f.bin plus g.bin); session S2 pulls f.bin.
    r1 = Reader(
        pickup_url(a, s1, "f.bin"),
        headers={"Range": f"bytes=0-{half - 1}"},
    )
    r2 = Reader(
        pickup_url(b, s1, "f.bin"),
        headers={"Range": f"bytes={half}-"},
    )
    r3 = Reader(pickup_url(a, s1, "g.bin"))
    r4 = Reader(pickup_url(b, s2, "f.bin"))
    for r in (r1, r2, r3, r4):
        r.start()

    assert r4.done.wait(90)
    assert r4.error is None
    # S2 (one pickup) is done; S1's three pickups together must have
    # received roughly the same amount - one slot per session, not per
    # request - and every response of S1 must have progressed.
    s1_got = r1.received + r2.received + r3.received
    s2_got = r4.received
    assert s2_got == len(f_body)
    assert 0.6 * s2_got <= s1_got <= 1.5 * s2_got, (s1_got, s2_got)
    assert r1.received > 0 and r2.received > 0 and r3.received > 0

    for r in (r1, r2, r3):
        assert r.done.wait(90)
        assert r.error is None
    assert bytes(r1.body) + bytes(r2.body) == f_body
    assert bytes(r3.body) == g_body
    assert bytes(r4.body) == f_body

    # With the cache class idle, the install class borrowed its share:
    # busy periods show the release class filling most of the link.
    last = period_now()
    assert wait_for(
        lambda: any(h["period"] >= last for h in active_history(a)),
        timeout=10,
    )
    hist = active_history(a)
    assert any(h["spent"]["release"] >= 0.75 * BUDGET for h in hist), hist
    for h in hist:
        total = h["spent"]["cache"] + h["spent"]["release"]
        assert total <= BUDGET + CHUNK, h


# ------------------------- a killed process frees its slots; the rest continue
def test_process_kill_frees_slots_and_downloads_continue(
    origin, proxy_pair, cache_dir
) -> None:
    a, b = proxy_pair
    cache_body = os.urandom(1024 * 1024)
    configure_origin(
        origin, "/k", etag='"k1"', body=cache_body, lang="*",
        vary_on_language=False, max_age=300,
    )
    rel_body = os.urandom(768 * 1024)
    _publish_release(a, origin, [("k.bin", "/dist/k.bin", rel_body)])
    sid = open_session(b.port).json()["session_id"]

    c1 = Reader(cache_url(a, "/k"))
    r1 = Reader(pickup_url(b, sid, "k.bin"))
    c1.start()
    r1.start()

    # Wait until both classes are actively being charged, then hard-kill
    # the web process serving the install pickup.
    assert wait_for(
        lambda: (
            egress_state(a)["spent"]["cache"] > 0
            and egress_state(a)["spent"]["release"] > 0
        )
        or any(
            h["spent"]["cache"] > 0 and h["spent"]["release"] > 0
            for h in active_history(a)
        ),
        timeout=30,
    )
    kill_period = period_now()
    b.kill()

    # The killed process's client observes a transport failure, never a
    # silently truncated body.
    assert r1.done.wait(30)
    assert r1.error is not None
    assert r1.received < len(rel_body)

    # The cache download on the surviving process completes intact.
    assert c1.done.wait(90)
    assert c1.error is None
    assert bytes(c1.body) == cache_body

    # A brand-new install session through the surviving process also
    # completes: the dead process's slot did not wedge the scheduler.
    sid2 = open_session(a.port).json()["session_id"]
    r2 = Reader(pickup_url(a, sid2, "k.bin"))
    r2.start()
    assert r2.done.wait(90)
    assert r2.error is None
    assert bytes(r2.body) == rel_body

    # By the next period at the latest the budget was being spent again.
    assert wait_for(
        lambda: any(
            h["period"] > kill_period
            and h["spent"]["cache"] + h["spent"]["release"] >= 0.5 * BUDGET
            for h in active_history(a)
        ),
        timeout=15,
    )


# ------------------------------------------------- limiter off: original path
def test_disabled_limiter_keeps_original_behaviour(origin, cache_dir) -> None:
    proxy = start_proxy(cache_dir, origin.port)  # no EGRESS_* env at all
    try:
        body = os.urandom(512 * 1024)
        configure_origin(
            origin, "/plain", etag='"p1"', body=body, lang="*",
            vary_on_language=False, max_age=300,
        )
        t0 = time.monotonic()
        r = httpx.get(cache_url(proxy, "/plain"), timeout=15)
        assert r.status_code == 200 and r.content == body
        r = httpx.get(cache_url(proxy, "/plain"), timeout=15)
        assert r.headers["X-Cache"] == "HIT"
        assert r.content == body
        # Unthrottled: half a megabyte twice must not take seconds.
        assert time.monotonic() - t0 < 5

        assert egress_state(proxy)["enabled"] is False
        # No scheduler state is created on disk when disabled.
        assert not (cache_dir / "egress").exists()

        # The release channel also streams unthrottled.
        rel_body = os.urandom(64 * 1024)
        _publish_release(proxy, origin, [("s.bin", "/dist/s.bin", rel_body)])
        sid = open_session(proxy.port).json()["session_id"]
        r = httpx.get(pickup_url(proxy, sid, "s.bin"), timeout=15)
        assert r.status_code == 200 and r.content == rel_body
    finally:
        proxy.stop()
