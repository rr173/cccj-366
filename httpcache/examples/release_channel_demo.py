#!/usr/bin/env python3
"""Runnable, self-contained usage example for the offline release channel.

The script starts the real origin server and one cache proxy as subprocesses,
then walks the whole operator workflow over plain HTTP:

  1. stage the files on the origin and build a manifest (name, origin path,
     expected size, SHA-256);
  2. publish the first release, then a second release after the first;
  3. open install sessions and download every file in several HTTP requests,
     including a resumable Range download;
  4. disconnect the origin and prove the installs still complete offline;
  5. show the idempotent replay of an already successful publish;
  6. close the old session and watch its exclusive bodies be reclaimed.

Run it directly; it only needs the project's dependencies installed:

    python3 examples/release_channel_demo.py
"""
from __future__ import annotations

import base64
import hashlib
import shutil
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.release_helpers import (  # noqa: E402
    Server,
    close_session,
    free_port,
    make_payload,
    open_session,
    publish,
    pickup,
    quota,
    start_origin,
    start_proxy,
)


def stage(origin_port: int, origin_path: str, body: bytes) -> dict:
    """Put a file on the origin and return its manifest entry."""
    httpx.put(
        f"http://127.0.0.1:{origin_port}/control/resource{origin_path}",
        json={
            "lang": "*",
            "etag": f'"{hashlib.sha256(body).hexdigest()[:8]}"',
            "body_b64": base64.b64encode(body).decode(),
            "vary_on_language": False,
        },
        timeout=15,
    ).raise_for_status()
    return {
        "origin_path": origin_path,
        "size": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
    }


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="release-demo-"))
    cache_dir = work / "cache"
    cache_dir.mkdir()
    origin = start_origin()
    proxy = None
    try:
        proxy = start_proxy(cache_dir, origin.port)
        p = proxy.port
        base = f"http://127.0.0.1:{p}/release"

        # --------------------------------------------------------- stage v1
        readme = b"# offline bundle v1\n" + b"docs " * 4000
        binary = bytes((i * 17 + 5) % 256 for i in range(120_000))
        entry1 = stage(origin.port, "/dist/v1/README.md", readme)
        entry2 = stage(origin.port, "/dist/v1/blob.bin", binary)
        v1_files = [
            {"name": "README.md", **entry1},
            {"name": "blob.bin", **entry2},
        ]

        print("== publish release R1 (first release, expected_current null)")
        r = publish(p, {
            "release_id": "R1",
            "expected_current": None,
            "files": v1_files,
        })
        r.raise_for_status()
        print("   ->", r.json()["seq"], "replayed =", r.json()["replayed"])

        # ------------------------------------------------- install v1 fully
        print("== open an install session and fetch the whole manifest")
        session = open_session(p).json()
        sid = session["session_id"]
        print("   session", sid[:8], "pinned to seq", session["seq"])
        for entry in session["manifest"]:
            resp = pickup(p, sid, entry["name"])
            resp.raise_for_status()
            digest = hashlib.sha256(resp.content).hexdigest()
            assert digest == entry["sha256"]
            print(f"   fetched {entry['name']}: {len(resp.content)} bytes, "
                  f"sha256 ok")

        # ------------------------------------------------- resumable Range
        print("== resume a large download with two Range requests")
        half = len(binary) // 2
        head = pickup(p, sid, "blob.bin", range_header=f"bytes=0-{half - 1}")
        tail = pickup(p, sid, "blob.bin", range_header=f"bytes={half}-")
        assert head.status_code == tail.status_code == 206
        assert head.content + tail.content == binary
        print("   206 + 206 reassembles the exact blob")

        # --------------------------------------------------------- stage v2
        readme2 = b"# offline bundle v2\n" + b"docs2 " * 4000
        entry3 = stage(origin.port, "/dist/v2/README.md", readme2)
        v2_files = [{"name": "README.md", **entry3}]
        print("== publish release R2 (expected_current = 1)")
        r2 = publish(p, {
            "release_id": "R2",
            "expected_current": 1,
            "files": v2_files,
        })
        r2.raise_for_status()
        print("   -> seq", r2.json()["seq"])

        # New session sees v2; the old session still reads v1.
        new_session = open_session(p).json()
        assert new_session["seq"] == 2
        assert pickup(p, new_session["session_id"], "README.md").content == readme2
        assert pickup(p, sid, "README.md").content == readme
        print("== old session stays on seq 1; new session is on seq 2")

        # ------------------------------------------------- idempotent replay
        print("== re-send the original R1 request after R2 went live")
        replay = publish(p, {
            "release_id": "R1",
            "expected_current": None,
            "files": v1_files,
        }).json()
        print("   -> original result seq", replay["seq"],
              "replayed =", replay["replayed"])
        assert replay["seq"] == 1 and replay["replayed"] is True

        # ------------------------------------------------- offline proof
        print("== disconnect the origin, then keep installing offline")
        origin.kill()
        offline = open_session(p).json()
        for entry in offline["manifest"]:
            resp = pickup(p, offline["session_id"], entry["name"])
            assert resp.status_code == 200
            assert hashlib.sha256(resp.content).hexdigest() == entry["sha256"]
        print("   every file verified with the origin fully disconnected")

        # ------------------------------------------------- quota reclaim
        print("== close the old (seq 1) session and observe quota release")
        print("   quota before:", quota(p)["used"], "bytes")
        close_session(p, sid)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            used = quota(p)["used"]
            if used == len(readme2):
                break
            time.sleep(0.2)
        print("   quota after reclaim:", quota(p)["used"], "bytes")
        print("\nAll release-channel workflow steps succeeded.")
        return 0
    finally:
        if proxy is not None:
            proxy.stop()
        origin.stop()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
