"""Shared egress scheduler: one link budget for every web process.

All cache-proxy processes serving the same ``CACHE_DIR`` share a single
egress link. This module meters the *response body bytes* each process hands
to the HTTP transport layer so that the two traffic classes - ordinary
cache downloads and offline install pickups - each get a guaranteed share
of the link when both are busy, and each can use the full link while the
other has nothing to send.

Design (see README "Shared egress scheduling"):

* **One shared state file.** ``<cache_dir>/egress/state.json`` holds the
  current period, per-class spent bytes and the per-class scheduling
  queues. Every mutation happens under an ``flock`` on a sibling lock
  file, so processes never lose an update.
* **Wall-clock periods.** The period index is ``time.time() //
  period_seconds``; every process on the host derives the same index, so
  all of them bill against the same window. A period starts with a fresh
  budget - unused balance never carries over, and bytes already charged
  (attempted sends) are never refunded within the period.
* **Charging.** A response is charged the exact length of each body chunk
  at the moment the chunk is handed to the HTTP transport. Cache hits,
  bodies still being fetched from the origin (each coalesced response is
  charged separately) and install-session Range bodies all count. Origin
  fetch traffic and response headers never count.
* **Guaranteed shares with borrowing.** Each class owns an allotment per
  period (``release_share`` of the budget for installs, the remainder for
  the cache). A class may spend beyond its allotment only while the other
  class shows no demand - no outstanding send request and no grant within
  a short grace window. A class whose demand arrives late may find part of
  its share borrowed for the current period; it always recovers the full
  share by the next period.
* **Scheduling slots.** The ordinary cache schedules per download
  response; install downloads schedule per install session, so a session
  issuing many concurrent pickups (even across processes) occupies one
  slot. Slots are served FIFO within a class and a served slot moves to
  the back, so persistent downloads take turns and latecomers cannot keep
  jumping the queue. Several responses of one session rotate through the
  session's single outstanding request slot, so they all progress.
* **No head-of-line blocking.** Only slots with an outstanding request
  compete; a client waiting for the origin to produce bytes or stuck on a
  network write holds no request and never blocks the others.
* **Exact shares, indivisible progress.** Grants split at quota
  boundaries, so configured shares and the period budget hold exactly; a
  class that would otherwise get nothing in a period still moves one
  whole chunk (the overshoot is charged), so every download keeps
  progressing no matter how small its share or how large its chunks.
* **Failure semantics.** Killed processes and disconnected clients lose
  their slots: dead pids are dropped on sight, and any slot silent for a
  full period is reaped at the next period rollover at the latest. The
  limiter never truncates a body and never trips the cache's slow-reader
  eviction; when it is disabled the original code paths run unchanged.
"""
from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import os
import time
import uuid
from typing import AsyncIterator, Iterator

CLASSES = ("cache", "release")
HISTORY_LIMIT = 32
# Largest body piece handed to the HTTP transport per send permit. Spool
# followers can read their source in arbitrarily large chunks; the wrapper
# re-chunks so one indivisible grant can never blow the period budget.
MAX_PIECE = 64 * 1024


class EgressScheduler:
    def __init__(self, settings) -> None:
        self.enabled = bool(
            settings.egress_enabled
            and settings.egress_period_bytes > 0
            and settings.egress_period_seconds > 0
        )
        if not self.enabled:
            return
        self.period_seconds = float(settings.egress_period_seconds)
        self.period_bytes = int(settings.egress_period_bytes)
        share = min(1.0, max(0.0, float(settings.egress_release_share)))
        release_allotment = int(self.period_bytes * share)
        self.allotment = {
            "release": release_allotment,
            "cache": self.period_bytes - release_allotment,
        }
        # Poll cadence for waiters and the grace window during which a
        # recently served class still counts as demanding (covers the gap
        # between two chunk requests of an active download).
        self.poll_interval = min(0.05, max(0.005, self.period_seconds / 20))
        self.demand_grace = min(0.25, self.period_seconds / 2)
        self._dir = os.path.join(os.path.abspath(settings.cache_dir), "egress")
        self._state_path = os.path.join(self._dir, "state.json")
        self._lock_path = os.path.join(self._dir, "state.lock")
        os.makedirs(self._dir, exist_ok=True)

    @classmethod
    def disabled(cls) -> "EgressScheduler":
        """A no-op scheduler for components constructed without one."""
        obj = cls.__new__(cls)
        obj.enabled = False
        return obj

    # ---------------------------------------------------------- state file
    def _default_state(self) -> dict:
        return {
            "version": 1,
            "period": None,
            "spent": {c: 0 for c in CLASSES},
            "grants": {c: 0 for c in CLASSES},
            "queues": {c: [] for c in CLASSES},
            "history": [],
        }

    def _read_state(self) -> dict:
        try:
            with open(self._state_path, "r", encoding="utf-8") as fh:
                state = json.load(fh)
        except FileNotFoundError:
            return self._default_state()
        # Tolerate older/partial payloads by filling missing keys.
        base = self._default_state()
        if not isinstance(state, dict):
            return base
        for key, value in base.items():
            state.setdefault(key, value)
        for key in ("spent", "grants", "queues"):
            for c in CLASSES:
                state[key].setdefault(c, 0 if key != "queues" else [])
        return state

    def _write_state(self, state: dict) -> None:
        tmp = f"{self._state_path}.tmp.{os.getpid()}.{uuid.uuid4().hex}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(state, fh)
            fh.flush()
        os.replace(tmp, self._state_path)

    @contextlib.contextmanager
    def _locked_state(self) -> Iterator[tuple[dict, list]]:
        """Yield (state, dirty[]) with the cross-process flock held.

        The caller mutates the state and sets ``dirty[0] = True`` when the
        file must be written back. A corrupt or unreadable file is replaced
        with a fresh one (the atomic write makes this a can't-happen path).
        """
        fh = open(self._lock_path, "a+")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                state = self._read_state()
            except Exception:  # noqa: BLE001 - rebuild a broken state file
                state = self._default_state()
            dirty = [False]
            yield state, dirty
            if dirty[0]:
                self._write_state(state)
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()

    # -------------------------------------------------------- period logic
    def _roll(self, state: dict, period: int, dirty: list) -> None:
        """Advance the accounting period and reap stale scheduling slots.

        A holder (one response of a slot) is stale when its process is dead
        or it has not been heard from for a full period; either way its send
        opportunity is released at the latest by the next period.
        """
        if state["period"] is None:
            state["period"] = period
            dirty[0] = True
        if period > state["period"]:
            state["history"].append(
                {
                    "period": state["period"],
                    "spent": dict(state["spent"]),
                    "grants": dict(state["grants"]),
                }
            )
            del state["history"][:-HISTORY_LIMIT]
            state["period"] = period
            for c in CLASSES:
                state["spent"][c] = 0
                state["grants"][c] = 0
            dirty[0] = True
        current = state["period"]
        for c in CLASSES:
            queue = state["queues"][c]
            for entry in list(queue):
                holders = entry["holders"]
                for token, holder in list(holders.items()):
                    if holder["seen"] < current - 1 or not _pid_alive(
                        holder["pid"]
                    ):
                        del holders[token]
                        dirty[0] = True
                        if entry.get("req_token") == token:
                            entry["req_token"] = None
                if not holders:
                    queue.remove(entry)
                    dirty[0] = True

    # --------------------------------------------------------- grant logic
    def _upsert(
        self,
        queue: list,
        sender_id: str,
        token: str,
        nbytes: int,
        period: int,
        dirty: list,
    ) -> dict:
        entry = next((e for e in queue if e["id"] == sender_id), None)
        if entry is None:
            entry = {
                "id": sender_id,
                "holders": {},
                "req_token": None,
                "req_bytes": 0,
                "last_grant": 0.0,
            }
            queue.append(entry)
            dirty[0] = True
        holder = entry["holders"].get(token)
        if (
            holder is None
            or holder["seen"] != period
            or holder["pid"] != os.getpid()
        ):
            entry["holders"][token] = {"pid": os.getpid(), "seen": period}
            dirty[0] = True
        # One outstanding request per slot. A second response of the same
        # install session does not clobber a pending request; it claims the
        # slot once that request has been served or has gone stale.
        if entry["req_token"] is None:
            entry["req_token"] = token
            entry["req_bytes"] = nbytes
            dirty[0] = True
        elif entry["req_token"] == token and entry["req_bytes"] != nbytes:
            entry["req_bytes"] = nbytes
            dirty[0] = True
        return entry

    @staticmethod
    def _is_effective_head(queue: list, entry: dict) -> bool:
        """True when no earlier slot in the class has a pending request."""
        for e in queue:
            if e["req_token"] is not None:
                return e is entry
        return False

    def _demanding(self, state: dict, class_name: str, now: float) -> bool:
        """True while a class has sendable body: a pending request or a
        grant within the grace window (an active download between chunks)."""
        for e in state["queues"][class_name]:
            if e["req_token"] is not None:
                return True
            if now - e["last_grant"] < self.demand_grace:
                return True
        return False

    def _grant_limit(self, state: dict, class_name: str, now: float) -> int | None:
        """Bytes this class may charge right now.

        Returns 0 when the class must wait for the next period, a positive
        byte limit otherwise, or ``None`` for the progress escape: a class
        that has received nothing this period may send one whole chunk even
        when its share is exhausted (the overshoot is charged), so a
        download always keeps progressing.
        """
        other = "release" if class_name == "cache" else "cache"
        spent_c = state["spent"][class_name]
        spent_o = state["spent"][other]
        remaining_total = self.period_bytes - spent_c - spent_o
        if remaining_total <= 0:
            return 0  # the link budget for this period is fully charged
        remaining_own = self.allotment[class_name] - spent_c
        if remaining_own > 0:
            return min(remaining_own, remaining_total)  # own guaranteed share
        if state["grants"][class_name] == 0:
            return None  # every demanding class moves at least one chunk
        if not self._demanding(state, other, now):
            return remaining_total  # borrow the idle class's share
        return 0

    def _try_grant(
        self, class_name: str, sender_id: str, token: str, nbytes: int
    ) -> int:
        """Charge up to ``nbytes`` against this period; 0 means keep waiting."""
        now = time.time()
        period = int(now // self.period_seconds)
        with self._locked_state() as (state, dirty):
            self._roll(state, period, dirty)
            queue = state["queues"][class_name]
            entry = self._upsert(queue, sender_id, token, nbytes,
                                 state["period"], dirty)
            if entry["req_token"] != token or not self._is_effective_head(
                queue, entry
            ):
                return 0
            limit = self._grant_limit(state, class_name, now)
            if limit == 0:
                return 0
            granted = entry["req_bytes"] if limit is None else min(
                entry["req_bytes"], limit
            )
            state["spent"][class_name] += granted
            state["grants"][class_name] += 1
            entry["last_grant"] = now
            entry["req_bytes"] -= granted
            if entry["req_bytes"] == 0:
                entry["req_token"] = None
                # Served slots go to the back: persistent downloads take
                # turns. A partially served slot keeps its place until its
                # chunk is fully sent.
                queue.remove(entry)
                queue.append(entry)
            dirty[0] = True
            return granted

    def _release_holder(
        self, class_name: str, sender_id: str, token: str
    ) -> None:
        period = int(time.time() // self.period_seconds)
        with self._locked_state() as (state, dirty):
            self._roll(state, period, dirty)
            queue = state["queues"][class_name]
            for entry in list(queue):
                if entry["id"] != sender_id:
                    continue
                if token in entry["holders"]:
                    del entry["holders"][token]
                    dirty[0] = True
                if entry["req_token"] == token:
                    entry["req_token"] = None
                    dirty[0] = True
                if not entry["holders"]:
                    queue.remove(entry)
                    dirty[0] = True

    # ------------------------------------------------------------ async API
    async def acquire(
        self, class_name: str, sender_id: str, token: str, nbytes: int
    ) -> int:
        """Wait for a send permit; returns the granted byte count (> 0).

        The grant may be smaller than requested when the class's remaining
        quota splits the chunk; the caller yields exactly that many bytes
        and re-acquires for the rest.
        """
        if not self.enabled:
            return nbytes
        while True:
            granted = await asyncio.to_thread(
                self._try_grant, class_name, sender_id, token, nbytes
            )
            if granted:
                return granted
            await asyncio.sleep(self.poll_interval)

    async def release_holder(
        self, class_name: str, sender_id: str, token: str
    ) -> None:
        """Drop one response's hold on a scheduling slot (best effort)."""
        if not self.enabled:
            return
        with contextlib.suppress(Exception):
            await asyncio.to_thread(
                self._release_holder, class_name, sender_id, token
            )

    async def throttled_stream(
        self, class_name: str, sender_id: str, inner: AsyncIterator[bytes]
    ) -> AsyncIterator[bytes]:
        """Wrap a body stream so every chunk waits for a send permit.

        The permit is acquired only once the chunk exists, so a client
        waiting for the origin or stuck on a network write never holds a
        send opportunity. Oversized source chunks are split into transport
        pieces of at most ``MAX_PIECE`` bytes, and a grant may split a
        piece further at a quota boundary; every emitted piece is charged
        by its actual length and emitted immediately, never buffered up.
        With the limiter disabled the inner stream is yielded through
        untouched.
        """
        if not self.enabled:
            async for chunk in inner:
                yield chunk
            return
        token = f"{os.getpid()}.{uuid.uuid4().hex}"
        pending = bytearray()
        try:
            async for chunk in inner:
                pending += chunk
                while pending:
                    granted = await self.acquire(
                        class_name, sender_id, token,
                        min(len(pending), MAX_PIECE),
                    )
                    yield bytes(pending[:granted])
                    del pending[:granted]
        finally:
            await self.release_holder(class_name, sender_id, token)

    # ------------------------------------------------------------- inspect
    def snapshot(self) -> dict:
        """Current shared state, for the admin endpoint and tests."""
        if not self.enabled:
            return {"enabled": False}
        period = int(time.time() // self.period_seconds)
        with self._locked_state() as (state, dirty):
            self._roll(state, period, dirty)
            return {
                "enabled": True,
                "period_seconds": self.period_seconds,
                "period_bytes": self.period_bytes,
                "allotment": dict(self.allotment),
                "period": state["period"],
                "spent": dict(state["spent"]),
                "grants": dict(state["grants"]),
                "queues": {
                    c: [
                        {
                            "id": e["id"],
                            "holders": len(e["holders"]),
                            "waiting": e["req_token"] is not None,
                        }
                        for e in state["queues"][c]
                    ]
                    for c in CLASSES
                },
                "history": list(state["history"]),
            }


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True
