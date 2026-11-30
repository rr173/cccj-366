"""Test fixtures: real uvicorn processes for origin and cache proxies.

Everything runs over real TCP sockets with real HTTP/1.1 framing so that
connection drops, slow clients and mid-stream aborts behave exactly as they
would in production. httpx is used synchronously; concurrency is expressed
with threads so that each simulated client can block independently on its
own socket.
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    last_exc: Exception | None = None
    while time.monotonic() < deadline:
        try:
            r = httpx.get(
                f"http://127.0.0.1:{port}/healthz", timeout=2.0
            )
            if r.status_code == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
        time.sleep(0.1)
    raise RuntimeError(f"server on port {port} never became ready: {last_exc}")


class ServerProcess:
    def __init__(self, module: str, port: int, env: dict[str, str]) -> None:
        self.port = port
        full_env = os.environ.copy()
        full_env["PYTHONPATH"] = str(ROOT) + os.pathsep + full_env.get(
            "PYTHONPATH", ""
        )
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
            _wait_ready(port)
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
        """SIGKILL, simulating a hard control-process crash."""
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)

    @property
    def pid(self) -> int:
        return self.proc.pid


@pytest.fixture
def work_dir(tmp_path: Path) -> Path:
    return tmp_path


@pytest.fixture
def origin(work_dir: Path):
    port = _free_port()
    server = ServerProcess("origin_server.app:app", port, {})
    yield server
    server.stop()


@pytest.fixture
def cache_dir(work_dir: Path) -> Path:
    d = work_dir / "cache"
    d.mkdir()
    return d


def _start_proxy(cache_dir: Path, origin_port: int) -> ServerProcess:
    port = _free_port()
    return ServerProcess(
        "cacheproxy.app:app",
        port,
        {
            "CACHE_DIR": str(cache_dir),
            "ORIGIN_BASE": f"http://127.0.0.1:{origin_port}",
            "CACHE_POLL_INTERVAL": "0.01",
            "CACHE_STALL_TIMEOUT": "20",
            "CACHE_SWEEP_INTERVAL": "2",
        },
    )


@pytest.fixture
def proxy(origin: ServerProcess, cache_dir: Path) -> ServerProcess:
    server = _start_proxy(cache_dir, origin.port)
    yield server
    server.stop()


@pytest.fixture
def proxy_pair(origin: ServerProcess, cache_dir: Path):
    """Two web processes sharing one cache directory."""
    first = _start_proxy(cache_dir, origin.port)
    second = _start_proxy(cache_dir, origin.port)
    yield first, second
    first.stop()
    second.stop()


# ----------------------------------------------------------------- helpers
def origin_url(server: ServerProcess, path: str) -> str:
    return f"http://127.0.0.1:{server.port}{path}"


def proxy_url(server: ServerProcess, path: str) -> str:
    return f"http://127.0.0.1:{server.port}/cache{path}"


def configure_origin(
    origin: ServerProcess,
    path: str,
    *,
    etag: str,
    body: bytes,
    lang: str = "*",
    max_age: int = 30,
    vary_on_language: bool = True,
    **faults,
) -> None:
    import base64

    payload = {
        "lang": lang,
        "etag": etag,
        "body_b64": base64.b64encode(body).decode(),
        "max_age": max_age,
        "vary_on_language": vary_on_language,
    }
    payload.update(faults)
    r = httpx.put(
        origin_url(origin, f"/control/resource{path}"), json=payload, timeout=10
    )
    r.raise_for_status()


def origin_hits(origin: ServerProcess, path: str) -> int:
    r = httpx.get(
        origin_url(origin, f"/control/hits{path}"), timeout=10
    )
    r.raise_for_status()
    return r.json()["hits"]


def purge(proxy: ServerProcess, path: str) -> dict:
    r = httpx.post(
        f"http://127.0.0.1:{proxy.port}/admin/purge{path}", timeout=10
    )
    r.raise_for_status()
    return r.json()


def reset_origin(origin: ServerProcess) -> None:
    httpx.post(origin_url(origin, "/control/reset"), timeout=10).raise_for_status()
