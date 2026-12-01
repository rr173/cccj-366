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


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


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
    # ---- Offline release channel ----------------------------------------
    # Independent capacity budget (bytes) for release-channel bodies. The
    # ordinary cache and all metadata are excluded; identical SHA-256 bodies
    # count once regardless of how many releases/sessions reference them.
    release_body_limit: int
    # Lifetime of an install session after open/last activity. Expired
    # sessions stop accepting new pickups immediately.
    release_session_ttl: float
    # Interval for release-channel sweeps: session expiry, orphaned
    # preparation reclamation and body garbage collection.
    release_sweep_interval: float
    # Streaming chunk size for release preparation and install downloads.
    release_chunk_size: int
    # ---- Shared egress scheduling --------------------------------------
    # Master switch for the shared egress limiter. When False (or when the
    # period budget is not positive) every response is streamed exactly as
    # before, with no scheduling state on disk.
    egress_enabled: bool
    # Length of one accounting period in seconds. All web processes derive
    # the same period index from the wall clock, so they bill against the
    # same window; unused budget never carries over to the next period.
    egress_period_seconds: float
    # Maximum body bytes handed to the HTTP transport per period, summed
    # over both traffic classes and over all web processes.
    egress_period_bytes: int
    # Fraction of the period budget reserved for offline install downloads
    # (0..1). The ordinary cache gets the remainder. A class may borrow the
    # other's unused share only while the other has no sendable body.
    egress_release_share: float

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
            release_body_limit=_env_int(
                "RELEASE_BODY_LIMIT_BYTES", 1024 * 1024 * 1024
            ),
            release_session_ttl=_env_float(
                "RELEASE_SESSION_TTL_SECONDS", 3600.0
            ),
            release_sweep_interval=_env_float(
                "RELEASE_SWEEP_INTERVAL_SECONDS", 10.0
            ),
            release_chunk_size=_env_int(
                "RELEASE_CHUNK_SIZE", 64 * 1024
            ),
            egress_enabled=_env_bool("EGRESS_LIMIT_ENABLED", False),
            egress_period_seconds=_env_float("EGRESS_PERIOD_SECONDS", 1.0),
            egress_period_bytes=_env_int("EGRESS_PERIOD_BYTES", 0),
            egress_release_share=_env_float("EGRESS_RELEASE_SHARE", 0.5),
        )
