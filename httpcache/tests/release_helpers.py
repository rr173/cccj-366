"""Helpers for the offline release channel HTTP tests."""
from __future__ import annotations

import base64
import hashlib
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            if httpx.get(
                f"http://127.0.0.1:{port}/healthz", timeout=2.0
            ).status_code == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.1)
    raise RuntimeError(f"port {port} never ready: {last}")


class Server:
    def __init__(self, module: str, port: int, env: dict[str, str]) -> None:
        self.port = port
        full_env = sys_env()
        full_env.update(env)
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                module,
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "warning",
            ],
            cwd=str(ROOT),
            env=full_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_ready(port)
        except Exception:
            self.stop()
            raise

    def stop(self) -> str:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        out = self.proc.stdout.read() if self.proc.stdout else b""
        return out.decode("utf-8", "replace")

    def kill(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)

    @property
    def pid(self) -> int:
        return self.proc.pid


def sys_env() -> dict[str, str]:
    import os

    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return env


# ----------------------------------------------------------------- HTTP API
def publish(port: int, payload: dict) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}/release/publish",
        json=payload,
        timeout=60,
    )


def open_session(port: int) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}/release/sessions", timeout=15
    )


def close_session(port: int, session_id: str) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}/release/sessions/{session_id}/close",
        timeout=15,
    )


def pickup(
    port: int,
    session_id: str,
    name: str,
    *,
    range_header: str | None = None,
    timeout: float = 30,
) -> httpx.Response:
    headers = {"Range": range_header} if range_header else {}
    return httpx.get(
        f"http://127.0.0.1:{port}/release/sessions/"
        f"{session_id}/files/{name}",
        headers=headers,
        timeout=timeout,
    )


def stream_pickup(
    port: int, session_id: str, name: str, *, chunk_size: int = 4096
):
    """Return (response, bytes) reading the pickup as a real stream."""
    with httpx.stream(
        "GET",
        f"http://127.0.0.1:{port}/release/sessions/"
        f"{session_id}/files/{name}",
        timeout=30,
    ) as r:
        body = b"".join(r.iter_bytes(chunk_size))
        return r, body


def quota(port: int) -> dict:
    return httpx.get(
        f"http://127.0.0.1:{port}/release/quota", timeout=10
    ).json()


# ---------------------------------------------------------- deployment plans
def create_plan(port: int, payload: dict) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}/deploy/plans", json=payload, timeout=15
    )


def get_plan(port: int, plan_id: str) -> httpx.Response:
    return httpx.get(
        f"http://127.0.0.1:{port}/deploy/plans/{plan_id}", timeout=15
    )


def list_plans(port: int) -> httpx.Response:
    return httpx.get(f"http://127.0.0.1:{port}/deploy/plans", timeout=15)


def claim(
    port: int, plan_id: str, device_id: str, request_id: str
) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}/deploy/plans/{plan_id}/claims",
        json={"device_id": device_id, "request_id": request_id},
        timeout=15,
    )


def job_pickup(
    port: int,
    job_id: str,
    name: str,
    *,
    range_header: str | None = None,
    timeout: float = 30,
) -> httpx.Response:
    headers = {"Range": range_header} if range_header else {}
    return httpx.get(
        f"http://127.0.0.1:{port}/deploy/jobs/{job_id}/files/{name}",
        headers=headers,
        timeout=timeout,
    )


def install_permit(port: int, job_id: str) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}/deploy/jobs/{job_id}/install-permit",
        timeout=15,
    )


def report_result(
    port: int, job_id: str, outcome: str, detail: str | None = None
) -> httpx.Response:
    payload: dict = {"outcome": outcome}
    if detail is not None:
        payload["detail"] = detail
    return httpx.post(
        f"http://127.0.0.1:{port}/deploy/jobs/{job_id}/result",
        json=payload,
        timeout=15,
    )


# ------------------------------------------------------------- origin setup
def configure_origin_file(
    origin_port: int, origin_path: str, body: bytes, etag: str = '"x"'
) -> str:
    payload = {
        "lang": "*",
        "etag": etag,
        "body_b64": base64.b64encode(body).decode(),
        "vary_on_language": False,
    }
    r = httpx.put(
        f"http://127.0.0.1:{origin_port}/control/resource{origin_path}",
        json=payload,
        timeout=15,
    )
    r.raise_for_status()
    return hashlib.sha256(body).hexdigest()


def origin_hits(origin_port: int, path: str) -> int:
    r = httpx.get(
        f"http://127.0.0.1:{origin_port}/control/hits{path}", timeout=10
    )
    r.raise_for_status()
    return r.json()["hits"]


def make_payload(
    release_id: str,
    expected_current,
    files: list[tuple[str, str, bytes]],
) -> dict:
    """Build a publish payload from (logical name, origin path, body)."""
    return {
        "release_id": release_id,
        "expected_current": expected_current,
        "files": [
            {
                "name": name,
                "origin_path": opath,
                "size": len(body),
                "sha256": hashlib.sha256(body).hexdigest(),
            }
            for name, opath, body in files
        ],
    }


def start_origin() -> Server:
    return Server("origin_server.app:app", free_port(), {})


def start_proxy(cache_dir: Path, origin_port: int, **env) -> Server:
    base = {
        "CACHE_DIR": str(cache_dir),
        "ORIGIN_BASE": f"http://127.0.0.1:{origin_port}",
        "CACHE_POLL_INTERVAL": "0.01",
        "CACHE_STALL_TIMEOUT": "20",
        "CACHE_SWEEP_INTERVAL": "2",
        "RELEASE_SWEEP_INTERVAL_SECONDS": "1",
        "RELEASE_SESSION_TTL_SECONDS": "600",
    }
    base.update({k: str(v) for k, v in env.items()})
    return Server("cacheproxy.app:app", free_port(), base)
