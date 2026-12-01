"""End-to-end HTTP tests for batched deployment plans.

Every test runs real uvicorn processes (origin + one or more cache proxies
sharing a directory) and drives the deployment channel exclusively through
HTTP, exactly as an operator and the managed devices would.

Covered here, among other things (the two required demonstrations):

* two web processes sharing one CACHE_DIR recover the same install job
  (claim replay by request id, permit recovery, result reporting after a
  process is SIGKILLed and after a full restart);
* after a normal release switch the plan still serves the version pinned at
  creation, and after an install failure is reported the plan stops: later
  batches are refused while an in-flight download of the current batch
  reads to completion.
"""
from __future__ import annotations

import hashlib
import threading
import time
from pathlib import Path

import httpx
import pytest

from .release_helpers import (
    Server,
    claim,
    close_session,
    configure_origin_file,
    create_plan,
    get_plan,
    install_permit,
    job_pickup,
    list_plans,
    make_payload,
    open_session,
    pickup,
    publish,
    quota,
    report_result,
    start_origin,
    start_proxy,
)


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
def proxy(origin: Server, cache_dir: Path) -> Server:
    server = start_proxy(cache_dir, origin.port)
    yield server
    server.stop()


def plan_payload(
    plan_id: str,
    batches: list[list[str]],
    *,
    max_concurrent: int = 2,
    permit_seconds: float = 60.0,
) -> dict:
    return {
        "plan_id": plan_id,
        "batches": batches,
        "max_concurrent": max_concurrent,
        "download_permit_seconds": permit_seconds,
    }


def device_status(plan: dict, device_id: str) -> str:
    for dev in plan["devices"]:
        if dev["device_id"] == device_id:
            return dev["status"]
    raise AssertionError(f"device {device_id} not in plan detail")


def wait_for(pred, timeout: float = 10.0, interval: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if pred():
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(interval)
    return False


# ==================================================================== create
def test_plan_creation_rules(origin, proxy) -> None:
    # No live version yet: a plan cannot pin anything.
    r = create_plan(proxy.port, plan_payload("p0", [["d1"]]))
    assert r.status_code == 409
    assert "no release version" in r.text

    body = b"creation-rules" * 200
    configure_origin_file(origin.port, "/d/cr", body)
    publish(proxy.port, make_payload("rel-cr", None, [("f", "/d/cr", body)]))

    # Validation failures.
    assert create_plan(
        proxy.port, plan_payload("p bad id", [["d1"]])
    ).status_code == 422
    assert create_plan(proxy.port, plan_payload("px", [])).status_code == 422
    assert create_plan(
        proxy.port, plan_payload("px", [["d1"], []])
    ).status_code == 422
    r = create_plan(proxy.port, plan_payload("px", [["d1"], ["d2", "d1"]]))
    assert r.status_code == 422
    assert "more than one batch" in r.text
    assert create_plan(
        proxy.port, plan_payload("px", [["d1"]], max_concurrent=0)
    ).status_code == 422
    assert create_plan(
        proxy.port, plan_payload("px", [["d1"]], permit_seconds=0)
    ).status_code == 422

    # A valid plan pins the live version.
    r = create_plan(proxy.port, plan_payload("p1", [["d1"], ["d2"]]))
    assert r.status_code == 201, r.text
    detail = r.json()
    assert detail["seq"] == 1
    assert detail["state"] == "active"
    assert detail["current_batch"] == 0
    assert detail["batch_count"] == 2
    assert detail["batches"] == [["d1"], ["d2"]]
    assert detail["stop_reason"] is None
    assert {d["device_id"]: d["status"] for d in detail["devices"]} == {
        "d1": "pending",
        "d2": "pending",
    }

    # One plan at a time, and plan ids are never reused.
    r = create_plan(proxy.port, plan_payload("p2", [["d3"]]))
    assert r.status_code == 409
    assert "still active" in r.text
    r = create_plan(proxy.port, plan_payload("p1", [["d3"]]))
    assert r.status_code == 409
    assert "never reused" in r.text

    # Listing and direct lookup agree; unknown plans are 404.
    plans = list_plans(proxy.port).json()["plans"]
    assert [p["plan_id"] for p in plans] == ["p1"]
    assert plans[0]["state"] == "active"
    assert get_plan(proxy.port, "no-such-plan").status_code == 404


# ================================================================ happy path
def test_full_rollout_batches_in_order(origin, proxy) -> None:
    body_a = b"alpha" * 3_000
    body_b = bytes((i * 7 + 3) % 256 for i in range(50_000))
    configure_origin_file(origin.port, "/dist/a", body_a)
    configure_origin_file(origin.port, "/dist/b", body_b)
    publish(
        proxy.port,
        make_payload(
            "rel-hp", None, [("a.bin", "/dist/a", body_a),
                             ("b.bin", "/dist/b", body_b)],
        ),
    )

    r = create_plan(
        proxy.port,
        plan_payload("rollout", [["dev-1", "dev-2"], ["dev-3"]],
                     max_concurrent=2, permit_seconds=120),
    )
    assert r.status_code == 201, r.text

    # A device of a later batch cannot claim yet; strangers cannot claim.
    r = claim(proxy.port, "rollout", "dev-3", "req-too-early")
    assert r.status_code == 409
    assert "batch 1" in r.text and "currently deploying batch 0" in r.text
    assert claim(proxy.port, "rollout", "ghost", "req-ghost").status_code == 403
    assert claim(proxy.port, "no-plan", "dev-1", "req-x").status_code == 404

    # Batch 0 claims.
    c1 = claim(proxy.port, "rollout", "dev-1", "req-d1")
    assert c1.status_code == 201, c1.text
    job1 = c1.json()
    assert job1["state"] == "leased"
    assert job1["batch_index"] == 0
    assert job1["seq"] == 1
    assert job1["download_deadline"] > time.time() + 60
    assert {f["name"] for f in job1["manifest"]} == {"a.bin", "b.bin"}
    c2 = claim(proxy.port, "rollout", "dev-2", "req-d2")
    assert c2.status_code == 201
    job2 = c2.json()

    # The origin dies: downloads continue from local storage, resumable.
    origin.kill()
    r1 = job_pickup(
        proxy.port, job1["job_id"], "b.bin", range_header="bytes=0-19999"
    )
    assert r1.status_code == 206
    assert r1.headers["Content-Range"] == f"bytes 0-19999/{len(body_b)}"
    r2 = job_pickup(
        proxy.port, job1["job_id"], "b.bin",
        range_header=f"bytes=20000-{len(body_b) - 1}",
    )
    assert r1.content + r2.content == body_b
    assert job_pickup(proxy.port, job1["job_id"], "a.bin").content == body_a
    bad = job_pickup(
        proxy.port, job1["job_id"], "b.bin", range_header="bytes=999999-"
    )
    assert bad.status_code == 416
    assert job_pickup(proxy.port, job1["job_id"], "nope").status_code == 404

    # A result cannot be reported before the install permit exists.
    assert report_result(proxy.port, job1["job_id"], "success").status_code == 409

    # Permits, then results; the batch advances only when complete.
    p1 = install_permit(proxy.port, job1["job_id"])
    assert p1.status_code == 200
    assert p1.json()["state"] == "permitted"
    assert p1.json()["replayed"] is False
    # After the permit, downloads for the job are closed.
    assert job_pickup(proxy.port, job1["job_id"], "a.bin").status_code == 409

    assert report_result(proxy.port, job1["job_id"], "success").status_code == 200
    plan = get_plan(proxy.port, "rollout").json()
    assert plan["current_batch"] == 0  # dev-2 still outstanding
    assert device_status(plan, "dev-1") == "succeeded"

    p2 = install_permit(proxy.port, job2["job_id"])
    assert p2.status_code == 200
    assert report_result(proxy.port, job2["job_id"], "success").status_code == 200
    plan = get_plan(proxy.port, "rollout").json()
    assert plan["current_batch"] == 1
    assert plan["state"] == "active"

    # dev-1 is done and cannot claim again.
    assert claim(proxy.port, "rollout", "dev-1", "req-d1b").status_code == 409

    # Batch 1 now opens.
    c3 = claim(proxy.port, "rollout", "dev-3", "req-d3")
    assert c3.status_code == 201
    job3 = c3.json()
    assert job3["batch_index"] == 1
    assert install_permit(proxy.port, job3["job_id"]).status_code == 200
    r = report_result(proxy.port, job3["job_id"], "success")
    assert r.status_code == 200
    assert r.json()["plan_state"] == "succeeded"

    plan = get_plan(proxy.port, "rollout").json()
    assert plan["state"] == "succeeded"
    assert plan["finished_at"] is not None
    assert all(d["status"] == "succeeded" for d in plan["devices"])
    assert plan["active_slots"] == 0

    # The plan finished: a new plan may be created; the old id stays burned.
    r = create_plan(proxy.port, plan_payload("next", [["dev-9"]]))
    assert r.status_code == 201, r.text
    assert r.json()["seq"] == 1
    assert create_plan(
        proxy.port, plan_payload("rollout", [["dev-9"]])
    ).status_code == 409


# ============================================ cross-process job recovery
def test_job_recovery_across_processes_and_restarts(origin, cache_dir):
    """The required two-process demonstration: one shared directory, one
    job, recovered through whichever process happens to answer."""
    first = start_proxy(cache_dir, origin.port)
    second = start_proxy(cache_dir, origin.port)
    try:
        body = b"recoverable" * 2_000
        configure_origin_file(origin.port, "/d/rec", body)
        publish(
            first.port, make_payload("rel-rec", None, [("f", "/d/rec", body)])
        )
        assert create_plan(
            first.port, plan_payload("plan-rec", [["dev-a"], ["dev-b"]])
        ).status_code == 201

        # Claim on process A; the identical request answered by process B
        # returns the same job (idempotency key = request_id).
        c = claim(first.port, "plan-rec", "dev-a", "req-shared-1")
        assert c.status_code == 201
        job_id = c.json()["job_id"]
        replay = claim(second.port, "plan-rec", "dev-a", "req-shared-1")
        assert replay.status_code == 200
        assert replay.json()["job_id"] == job_id
        assert replay.json()["replayed"] is True
        assert replay.json()["state"] == "leased"
        # The same request id bound to different parameters conflicts.
        assert (
            claim(second.port, "plan-rec", "dev-x", "req-shared-1").status_code
            == 409
        )

        # The permit is granted by process B and recorded before answering.
        p = install_permit(second.port, job_id)
        assert p.status_code == 200
        assert p.json()["state"] == "permitted"

        # SIGKILL process A: nothing about the job is lost.
        first.kill()
        again = claim(second.port, "plan-rec", "dev-a", "req-shared-1")
        assert again.status_code == 200
        assert again.json()["state"] == "permitted"  # 找回原作业及其状态
        # Re-requesting the permit returns the original grant.
        p2 = install_permit(second.port, job_id)
        assert p2.status_code == 200
        assert p2.json()["replayed"] is True

        # Report the result through B; replay and contradiction handling.
        r = report_result(second.port, job_id, "success")
        assert r.status_code == 200
        assert r.json()["plan_state"] == "active"  # batch 1 still pending
        r2 = report_result(second.port, job_id, "success")
        assert r2.status_code == 200
        assert r2.json()["replayed"] is True
        conflict = report_result(second.port, job_id, "failure")
        assert conflict.status_code == 409

        # Kill every process; a fresh one on the same directory still finds
        # the job, its recorded result and the plan state.
        second.kill()
        third = start_proxy(cache_dir, origin.port)
        try:
            recovered = claim(third.port, "plan-rec", "dev-a", "req-shared-1")
            assert recovered.status_code == 200
            assert recovered.json()["job_id"] == job_id
            assert recovered.json()["state"] == "succeeded"
            r3 = report_result(third.port, job_id, "success")
            assert r3.status_code == 200
            assert r3.json()["replayed"] is True
            plan = get_plan(third.port, "plan-rec").json()
            assert device_status(plan, "dev-a") == "succeeded"
            assert device_status(plan, "dev-b") == "pending"
        finally:
            third.stop()
    finally:
        first.stop()
        second.stop()


# ================================================== download permit expiry
def test_download_permit_expiry_releases_slot_and_allows_reclaim(
    origin, cache_dir
):
    proxy = start_proxy(cache_dir, origin.port)
    try:
        body = b"expiry" * 1_000
        configure_origin_file(origin.port, "/d/exp", body)
        publish(
            proxy.port, make_payload("rel-exp", None, [("f", "/d/exp", body)])
        )
        assert create_plan(
            proxy.port,
            plan_payload(
                "plan-exp", [["dev-1", "dev-2"]],
                max_concurrent=1, permit_seconds=1.0,
            ),
        ).status_code == 201

        c1 = claim(proxy.port, "plan-exp", "dev-1", "req-e1")
        assert c1.status_code == 201
        job1 = c1.json()["job_id"]
        # The single slot is taken by the lease.
        r = claim(proxy.port, "plan-exp", "dev-2", "req-e2")
        assert r.status_code == 429

        time.sleep(1.4)  # let the download permit expire
        # Late requests on the expired job are all rejected.
        assert job_pickup(proxy.port, job1, "f").status_code == 410
        assert install_permit(proxy.port, job1).status_code == 410
        assert report_result(proxy.port, job1, "failure").status_code == 410

        # The original claim request still recovers the (expired) job state.
        replay = claim(proxy.port, "plan-exp", "dev-1", "req-e1")
        assert replay.status_code == 200
        assert replay.json()["state"] == "expired"
        assert replay.json()["job_id"] == job1

        # The slot was released: the device re-claims with a NEW request id
        # and gets a NEW job id.
        c2 = claim(proxy.port, "plan-exp", "dev-1", "req-e1-new")
        assert c2.status_code == 201
        job2 = c2.json()["job_id"]
        assert job2 != job1
        assert c2.json()["state"] == "leased"

        # The expired job occupies no slot and cannot be revived; the new
        # job proceeds normally.
        assert install_permit(proxy.port, job2).status_code == 200
        assert report_result(proxy.port, job2, "success").status_code == 200
        plan = get_plan(proxy.port, "plan-exp").json()
        assert device_status(plan, "dev-1") == "succeeded"
        dev1 = next(
            d for d in plan["devices"] if d["device_id"] == "dev-1"
        )
        assert dev1["job_count"] == 2  # expired + succeeded jobs recorded
    finally:
        proxy.stop()


def test_permit_holds_slot_until_result(origin, proxy) -> None:
    body = b"slot-holder" * 500
    configure_origin_file(origin.port, "/d/slot", body)
    publish(
        proxy.port, make_payload("rel-slot", None, [("f", "/d/slot", body)])
    )
    assert create_plan(
        proxy.port,
        plan_payload("plan-slot", [["dev-1", "dev-2"]], max_concurrent=1),
    ).status_code == 201

    job1 = claim(proxy.port, "plan-slot", "dev-1", "req-s1").json()["job_id"]
    assert install_permit(proxy.port, job1).status_code == 200
    # A permitted job keeps occupying its slot (no expiry applies).
    r = claim(proxy.port, "plan-slot", "dev-2", "req-s2")
    assert r.status_code == 429
    plan = get_plan(proxy.port, "plan-slot").json()
    assert plan["active_slots"] == 1

    assert report_result(proxy.port, job1, "success").status_code == 200
    # The slot freed only when the result was reported.
    c = claim(proxy.port, "plan-slot", "dev-2", "req-s2")
    assert c.status_code == 201


# ===================================================== failure stops the plan
def test_failure_stops_plan_and_settles_before_new_plan(origin, proxy) -> None:
    body = b"stop-plan" * 1_000
    configure_origin_file(origin.port, "/d/stop", body)
    publish(
        proxy.port, make_payload("rel-stop", None, [("f", "/d/stop", body)])
    )
    assert create_plan(
        proxy.port,
        plan_payload(
            "plan-stop", [["dev-1", "dev-2"], ["dev-3"]], max_concurrent=3
        ),
    ).status_code == 201

    job1 = claim(proxy.port, "plan-stop", "dev-1", "req-f1").json()["job_id"]
    job2 = claim(proxy.port, "plan-stop", "dev-2", "req-f2").json()["job_id"]
    assert install_permit(proxy.port, job1).status_code == 200
    assert install_permit(proxy.port, job2).status_code == 200

    # First failure: the plan stops issuing anything new.
    r = report_result(proxy.port, job1, "failure", detail="disk full")
    assert r.status_code == 200
    assert r.json()["plan_state"] == "stopping"

    # Later batches cannot claim; no new plan can be created yet.
    r = claim(proxy.port, "plan-stop", "dev-3", "req-f3")
    assert r.status_code == 409
    assert "stopping" in r.text
    r = create_plan(proxy.port, plan_payload("plan-after", [["dev-9"]]))
    assert r.status_code == 409
    assert "still active or settling" in r.text

    # The already-permitted device can still report; that settles the plan.
    r = report_result(proxy.port, job2, "success")
    assert r.status_code == 200
    assert r.json()["plan_state"] == "failed"

    plan = get_plan(proxy.port, "plan-stop").json()
    assert plan["state"] == "failed"
    assert "dev-1" in plan["stop_reason"]
    assert "disk full" in plan["stop_reason"]
    assert device_status(plan, "dev-1") == "failed"
    assert device_status(plan, "dev-2") == "succeeded"
    assert device_status(plan, "dev-3") == "pending"
    assert plan["active_slots"] == 0

    # Decisions stay replayable after the plan ended.
    replay = report_result(proxy.port, job1, "failure")
    assert replay.status_code == 200
    assert replay.json()["replayed"] is True
    assert report_result(proxy.port, job1, "success").status_code == 409
    permit_replay = install_permit(proxy.port, job2)
    assert permit_replay.status_code == 200
    assert permit_replay.json()["replayed"] is True

    # Fully settled: the next plan starts, and the failed id stays burned.
    assert create_plan(
        proxy.port, plan_payload("plan-after", [["dev-3"]])
    ).status_code == 201
    assert create_plan(
        proxy.port, plan_payload("plan-stop", [["dev-3"]])
    ).status_code == 409


def test_failure_aborts_leased_jobs_of_current_batch(origin, proxy) -> None:
    body = b"abort-leased" * 800
    configure_origin_file(origin.port, "/d/ab", body)
    publish(proxy.port, make_payload("rel-ab", None, [("f", "/d/ab", body)]))
    assert create_plan(
        proxy.port,
        plan_payload("plan-ab", [["dev-1", "dev-2"]], max_concurrent=2),
    ).status_code == 201

    job1 = claim(proxy.port, "plan-ab", "dev-1", "req-a1").json()["job_id"]
    job2 = claim(proxy.port, "plan-ab", "dev-2", "req-a2").json()["job_id"]
    # dev-1 gets the permit and fails; dev-2 is still only leased.
    assert install_permit(proxy.port, job1).status_code == 200
    assert report_result(proxy.port, job1, "failure").status_code == 200

    # dev-2's leased job was aborted: nothing is served for it anymore.
    assert job_pickup(proxy.port, job2, "f").status_code == 410
    assert install_permit(proxy.port, job2).status_code == 410
    assert report_result(proxy.port, job2, "success").status_code == 410
    replay = claim(proxy.port, "plan-ab", "dev-2", "req-a2")
    assert replay.status_code == 200
    assert replay.json()["state"] == "aborted"

    plan = get_plan(proxy.port, "plan-ab").json()
    assert plan["state"] == "failed"  # no permitted jobs left: settled
    assert device_status(plan, "dev-2") == "aborted"


# ============================ release switch: pinning, retention, reclamation
def test_release_switch_keeps_plan_version_and_retains_bodies(
    origin, proxy
) -> None:
    body1 = b"version-one" * 2_000
    body2 = b"version-two" * 2_000
    configure_origin_file(origin.port, "/d/v", body1)
    publish(proxy.port, make_payload("rel-v1", None, [("f", "/d/v", body1)]))

    # The plan pins seq 1; not a single download permit is issued yet.
    assert create_plan(
        proxy.port, plan_payload("plan-pin", [["dev-1"]])
    ).status_code == 201

    # A normal release switch installs seq 2 with different content.
    configure_origin_file(origin.port, "/d/v", body2, etag='"v2"')
    publish(proxy.port, make_payload("rel-v2", 1, [("f", "/d/v", body2)]))
    assert open_session(proxy.port).json()["seq"] == 2

    # Both versions' bodies are retained and charged (deduped by content).
    assert quota(proxy.port)["used"] == len(body1) + len(body2)

    # The plan still hands out the creation-time version.
    c = claim(proxy.port, "plan-pin", "dev-1", "req-p1")
    assert c.status_code == 201
    job = c.json()
    assert job["seq"] == 1
    assert job["manifest"][0]["sha256"] == hashlib.sha256(body1).hexdigest()
    r = job_pickup(proxy.port, job["job_id"], "f")
    assert r.content == body1
    assert r.headers["X-Release-Seq"] == "1"

    # Ordinary install sessions are unaffected and see the live version.
    sid = open_session(proxy.port).json()["session_id"]
    assert pickup(proxy.port, sid, "f").content == body2

    # Finish the plan; its exclusive bodies are then reclaimable.
    assert install_permit(proxy.port, job["job_id"]).status_code == 200
    assert report_result(proxy.port, job["job_id"], "success").status_code == 200
    assert get_plan(proxy.port, "plan-pin").json()["state"] == "succeeded"
    assert wait_for(lambda: quota(proxy.port)["used"] == len(body2))
    # New sessions still install the live version after reclamation.
    sid2 = open_session(proxy.port).json()["session_id"]
    assert pickup(proxy.port, sid2, "f").content == body2


def test_in_flight_download_completes_after_plan_stops(origin, proxy) -> None:
    """The second required demonstration: what a currently downloading
    device sees when another device of its batch reports a failure."""
    body = bytes((i * 11 + 5) % 256 for i in range(400_000))
    configure_origin_file(origin.port, "/d/flight", body)
    publish(
        proxy.port, make_payload("rel-fl", None, [("f", "/d/flight", body)])
    )
    assert create_plan(
        proxy.port,
        plan_payload("plan-fl", [["dev-1", "dev-2"], ["dev-3"]],
                     max_concurrent=2),
    ).status_code == 201

    job1 = claim(proxy.port, "plan-fl", "dev-1", "req-fl1").json()["job_id"]
    job2 = claim(proxy.port, "plan-fl", "dev-2", "req-fl2").json()["job_id"]
    assert install_permit(proxy.port, job2).status_code == 200

    # dev-1 downloads slowly in the background (still only leased).
    got: dict = {}
    started = threading.Event()

    def slow_download() -> None:
        try:
            with httpx.stream(
                "GET",
                f"http://127.0.0.1:{proxy.port}/deploy/jobs/{job1}/files/f",
                timeout=30,
            ) as r:
                got["status"] = r.status_code
                started.set()
                buf = bytearray()
                for chunk in r.iter_bytes(2_048):
                    buf += chunk
                    time.sleep(0.005)
                got["body"] = bytes(buf)
        except Exception as exc:  # noqa: BLE001
            got["error"] = exc

    t = threading.Thread(target=slow_download)
    t.start()
    assert started.wait(timeout=10)
    time.sleep(0.3)  # the download is provably in flight

    # dev-2 reports a failure mid-download: the plan stops.
    assert report_result(proxy.port, job2, "failure").status_code == 200

    # The accepted download still reads to completion, byte exact.
    t.join(timeout=30)
    assert got.get("error") is None
    assert got["status"] == 200
    assert got["body"] == body

    # But nothing new is served for dev-1's (now aborted) job.
    assert job_pickup(proxy.port, job1, "f").status_code == 410
    assert install_permit(proxy.port, job1).status_code == 410
    assert report_result(proxy.port, job1, "success").status_code == 410

    # The next batch is refused, and the plan is settled once dev-2's
    # report (the only permitted job) is in.
    assert claim(proxy.port, "plan-fl", "dev-3", "req-fl3").status_code == 409
    plan = get_plan(proxy.port, "plan-fl").json()
    assert plan["state"] == "failed"
    assert device_status(plan, "dev-1") == "aborted"
    assert device_status(plan, "dev-2") == "failed"


# ================================================================ egress
def test_job_pickups_use_shared_release_egress_budget(origin, cache_dir):
    env = {
        "EGRESS_LIMIT_ENABLED": "1",
        "EGRESS_PERIOD_SECONDS": "0.5",
        "EGRESS_PERIOD_BYTES": str(128 * 1024),
        "EGRESS_RELEASE_SHARE": "0.5",
    }
    proxy = start_proxy(cache_dir, origin.port, **env)
    try:
        body = bytes((i * 3 + 1) % 256 for i in range(200_000))
        configure_origin_file(origin.port, "/d/eg", body)
        publish(
            proxy.port, make_payload("rel-eg", None, [("f", "/d/eg", body)])
        )
        assert create_plan(
            proxy.port, plan_payload("plan-eg", [["dev-1"]])
        ).status_code == 201
        job = claim(proxy.port, "plan-eg", "dev-1", "req-eg1").json()[
            "job_id"
        ]

        r = job_pickup(proxy.port, job, "f", timeout=60)
        assert r.status_code == 200
        assert r.content == body

        # Every body byte was charged to the release class of the shared
        # egress budget (sum over finalized periods plus the current one).
        def release_spent() -> int:
            snap = httpx.get(
                f"http://127.0.0.1:{proxy.port}/admin/egress", timeout=10
            ).json()
            total = snap["spent"]["release"]
            total += sum(h["spent"]["release"] for h in snap["history"])
            return total

        assert wait_for(lambda: release_spent() >= len(body))

        # Ordinary cache traffic still works alongside the plan.
        configure_origin_file(origin.port, "/cache-me", b"c" * 1_000)
        warm = httpx.get(
            f"http://127.0.0.1:{proxy.port}/cache/cache-me", timeout=30
        )
        assert warm.status_code == 200
    finally:
        proxy.stop()


# ==================================================== ordinary channel intact
def test_ordinary_sessions_and_cache_unaffected_by_plans(origin, proxy) -> None:
    body = b"ordinary" * 1_000
    configure_origin_file(origin.port, "/d/ord", body)
    publish(
        proxy.port, make_payload("rel-ord", None, [("f", "/d/ord", body)])
    )
    assert create_plan(
        proxy.port, plan_payload("plan-ord", [["dev-1"]])
    ).status_code == 201

    # Ordinary install sessions work exactly as before while a plan runs.
    s = open_session(proxy.port).json()
    assert s["seq"] == 1
    assert pickup(proxy.port, s["session_id"], "f").content == body
    assert close_session(proxy.port, s["session_id"]).status_code == 200

    # And the plain cache path is untouched.
    configure_origin_file(origin.port, "/plain", b"plain-body")
    r = httpx.get(f"http://127.0.0.1:{proxy.port}/cache/plain", timeout=15)
    assert r.status_code == 200
    assert r.content == b"plain-body"
