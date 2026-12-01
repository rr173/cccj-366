#!/usr/bin/env python3
"""Runnable, self-contained usage example for batched deployment plans.

The script starts the real origin server plus TWO cache-proxy web processes
sharing one cache directory, then walks a small fleet rollout over plain
HTTP, including the required recovery and failure demonstrations:

  1. publish release v1 and create a deployment plan (two batches, a
     concurrency limit and a download-permit duration);
  2. dev-01 claims via process A, downloads with a Range resume split
     across both processes, and takes its install permit via process B;
  3. a normal publish switches the live version to v2 — the plan keeps
     serving v1 to its devices;
  4. the origin is disconnected; process A is SIGKILLed; dev-02 recovers
     the very same job through process B by re-sending its claim request
     id, downloads offline, and takes its permit;
  5. dev-01 reports a FAILURE: the plan stops, the next batch is refused,
     no new plan can start while dev-02's permit is still open;
  6. dev-02 (already permitted) reports success, the plan settles, and
     only then can the next plan be created.

Run it directly; it only needs the project's dependencies installed:

    python3 examples/deploy_demo.py
"""
from __future__ import annotations

import hashlib
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.release_helpers import (  # noqa: E402
    Server,
    claim,
    configure_origin_file,
    create_plan,
    get_plan,
    install_permit,
    job_pickup,
    make_payload,
    publish,
    report_result,
    start_origin,
    start_proxy,
)


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="deploy-demo-"))
    cache_dir = work / "cache"
    cache_dir.mkdir()
    origin = start_origin()
    proxy_a: Server | None = None
    proxy_b: Server | None = None
    try:
        proxy_a = start_proxy(cache_dir, origin.port)
        proxy_b = start_proxy(cache_dir, origin.port)
        a, b = proxy_a.port, proxy_b.port

        # ------------------------------------------------- stage + publish
        app_v1 = b"app-v1 " * 30_000
        cfg_v1 = b"config-v1 " * 5_000
        configure_origin_file(origin.port, "/dist/v1/app.bin", app_v1)
        configure_origin_file(origin.port, "/dist/v1/cfg.bin", cfg_v1)
        r = publish(a, make_payload(
            "rel-v1", None,
            [("app.bin", "/dist/v1/app.bin", app_v1),
             ("cfg.bin", "/dist/v1/cfg.bin", cfg_v1)],
        ))
        assert r.status_code == 200, r.text
        print(f"== published v1 as seq {r.json()['seq']} via process A")

        # -------------------------------------------------- create the plan
        plan = {
            "plan_id": "plan-001",
            "batches": [["dev-01", "dev-02"], ["dev-03"]],
            "max_concurrent": 2,
            "download_permit_seconds": 300,
        }
        r = create_plan(a, plan)
        assert r.status_code == 201, r.text
        print("== created plan-001 pinned to seq "
              f"{r.json()['seq']}: batches [[dev-01, dev-02], [dev-03]], "
              "max 2 concurrent jobs, 300s download permit")

        # ------------------- dev-01: claim on A, download across A and B
        print("== dev-01 claims its job on process A")
        c = claim(a, "plan-001", "dev-01", "dev-01-claim-1")
        assert c.status_code == 201, c.text
        job1 = c.json()["job_id"]
        print(f"   job {job1[:8]} leased; manifest: "
              f"{[f['name'] for f in c.json()['manifest']]}")
        half = len(app_v1) // 2
        p1 = job_pickup(a, job1, "app.bin", range_header=f"bytes=0-{half - 1}")
        p2 = job_pickup(b, job1, "app.bin", range_header=f"bytes={half}-")
        assert p1.content + p2.content == app_v1
        assert job_pickup(b, job1, "cfg.bin").content == cfg_v1
        print("   app.bin reassembled from two processes, byte exact")
        perm = install_permit(b, job1)
        assert perm.status_code == 200 and perm.json()["state"] == "permitted"
        print("   install permit granted by process B")

        # ------------- a normal release switch does not move the plan
        app_v2 = b"app-v2 " * 30_000
        configure_origin_file(origin.port, "/dist/v2/app.bin", app_v2)
        configure_origin_file(origin.port, "/dist/v2/cfg.bin", cfg_v1)
        r = publish(b, make_payload(
            "rel-v2", 1,
            [("app.bin", "/dist/v2/app.bin", app_v2),
             ("cfg.bin", "/dist/v2/cfg.bin", cfg_v1)],
        ))
        assert r.status_code == 200, r.text
        print(f"== normal publish switched the live version to seq "
              f"{r.json()['seq']}")
        c2 = claim(a, "plan-001", "dev-02", "dev-02-claim-1")
        assert c2.status_code == 201, c2.text
        job2 = c2.json()["job_id"]
        assert c2.json()["seq"] == 1
        assert c2.json()["manifest"][0]["sha256"] == hashlib.sha256(
            app_v1
        ).hexdigest()
        assert job_pickup(a, job2, "app.bin").content == app_v1
        print("   the plan still serves v1 to dev-02 (pinned at creation)")

        # ---- origin disconnected + process A SIGKILLed: recover through B
        print("== origin disconnected, process A SIGKILLed")
        origin.kill()
        proxy_a.kill()
        rec = claim(b, "plan-001", "dev-02", "dev-02-claim-1")
        assert rec.status_code == 200 and rec.json()["job_id"] == job2
        print(f"   dev-02 re-sent its claim to B and recovered job "
              f"{job2[:8]} (state {rec.json()['state']})")
        assert job_pickup(b, job2, "cfg.bin").content == cfg_v1
        print("   offline download via B completed")
        assert install_permit(b, job2).status_code == 200
        print("   dev-02 permitted via B")

        # ---------------- dev-01 fails: the plan stops issuing anything
        print("== dev-01 reports an install FAILURE")
        r = report_result(b, job1, "failure",
                          detail="post-install health check failed")
        assert r.status_code == 200
        print(f"   plan state now: {r.json()['plan_state']}")
        r = claim(b, "plan-001", "dev-03", "dev-03-claim-1")
        print(f"   dev-03 (next batch) claim -> {r.status_code}")
        assert r.status_code == 409
        r = create_plan(b, {**plan, "plan_id": "plan-002"})
        print(f"   new plan while dev-02 is still permitted -> "
              f"{r.status_code}")
        assert r.status_code == 409

        # -------- dev-02 (already permitted) reports; the plan settles
        print("== dev-02 reports success; the plan settles")
        r = report_result(b, job2, "success")
        assert r.status_code == 200 and r.json()["plan_state"] == "failed"
        detail = get_plan(b, "plan-001").json()
        print(f"== plan-001 final: {detail['state']} "
              f"(stop reason: {detail['stop_reason']})")
        for dev in detail["devices"]:
            print(f"   {dev['device_id']}: {dev['status']}")
        assert detail["state"] == "failed"

        r = create_plan(b, {**plan, "plan_id": "plan-002",
                            "batches": [["dev-03"]]})
        assert r.status_code == 201, r.text
        print("== once settled, plan-002 starts for the remaining devices")

        print("\nAll deployment-plan workflow steps succeeded.")
        return 0
    finally:
        if proxy_a is not None:
            proxy_a.stop()
        if proxy_b is not None:
            proxy_b.stop()
        origin.stop()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
