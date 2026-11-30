"""Runtime configuration for the cache proxy.

All settings can be provided through environment variables so that several
uvicorn worker processes (or separate uvicorn invocations) can share one
cache directory without any extra coordination channel.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return float(raw)


@dataclass(frozen=True)
class Settings:
    cache_dir: str
    origin_base: str
    # Maximum number of bytes a single subscriber may lag behind the amount
    # the origin fetch has spooled before that subscriber is abandoned.
    # Prevents a slow client from growing the spool without bound.
    max_lag_bytes: int
    # Seconds a subscriber may stall (no progress) before being abandoned.
    stall_timeout: float
    # Polling interval used by cross-process followers and slow waiters.
    poll_interval: float
    # Interval at which this process sweeps orphaned temp files / dead refs.
    sweep_interval: float
    # Seconds to wait for the origin response headers / connect.
    origin_timeout: float

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            cache_dir=os.environ.get("CACHE_DIR", "./cache-data"),
            origin_base=os.environ.get("ORIGIN_BASE", "http://127.0.0.1:9001"),
            max_lag_bytes=_env_int("CACHE_MAX_LAG_BYTES", 32 * 1024 * 1024),
            stall_timeout=_env_float("CACHE_STALL_TIMEOUT", 300.0),
            poll_interval=_env_float("CACHE_POLL_INTERVAL", 0.02),
            sweep_interval=_env_float("CACHE_SWEEP_INTERVAL", 30.0),
            origin_timeout=_env_float("CACHE_ORIGIN_TIMEOUT", 30.0),
        )
