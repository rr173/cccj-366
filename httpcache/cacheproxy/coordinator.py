"""Fetch coordination: single-flight origin downloads with streaming fan-out.

Two levels of coalescing are implemented:

* Within one process, an ``asyncio`` registry maps a fetch key
  (path, language key, conditional-flag, etag) to a :class:`LocalFetch`.
  Coroutines subscribe to it and receive bytes as they arrive.
* Across processes, the first process takes an ``flock`` on a temp lock
  file and downloads to a spool file. Other processes become followers:
  they poll the spool size, stream the same bytes from offset zero through
  their own file descriptor, and detect a dead owner through the flock.
  Remote followers register themselves with an ``rref`` file so that the
  owner does not abort a download that only remote processes still need.

Only a fully received, Content-Length validated 200 is renamed into the
immutable blob directory and inserted into SQLite; anything short of that
ends in a failure marker and never becomes a cache entry.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import fcntl
import os
import time
import uuid
from typing import Any

import httpx

from .config import Settings
from .database import Database, Entry
from .http_utils import LANG_WILDCARD, expires_at, vary_is_language
from .storage import Storage

DEFAULT_TTL = 60
CHUNK = 64 * 1024
# Blobs younger than this are never garbage collected even if the GC process
# cannot yet see the referencing DB row (cross-process commit visibility).
BLOB_GC_GRACE_SECONDS = 2.0


class FetchError(RuntimeError):
    """Raised when an origin fetch cannot deliver the full representation."""


class FetchAborted(FetchError):
    """The fetch was stopped (last subscriber left / purge / origin drop)."""


class FetchSettled(FetchError):
    """Another process finished the fetch and published a cache entry.

    Raised to signal the request handler to re-read the database instead of
    starting a redundant origin fetch or following a vanished spool.
    """


@dataclasses.dataclass
class ResponseMeta:
    status: int = 0
    etag: str | None = None
    content_type: str | None = None
    cache_control: str | None = None
    vary: str | None = None
    content_length: int | None = None
    headers_ready: asyncio.Event = dataclasses.field(
        default_factory=asyncio.Event
    )
    failure: BaseException | None = None


class Subscriber:
    """Liveness/refcount marker for one client reading an in-process fetch.

    Bytes are not pushed through queues: every reader streams the spool file
    from offset zero at its own pace, so a slow client can never apply
    back-pressure to the origin download or to faster clients.
    """

    def __init__(self, fetch: "LocalFetch") -> None:
        self.fetch = fetch
        self.offset = 0
        self.done = False
        self.last_progress = time.monotonic()
        # Set by the app layer when the shared egress limiter paces this
        # subscriber: scheduler-induced lag must not trip the slow-reader
        # eviction below. Never set when the limiter is disabled.
        self.egress_throttled = False

    def close(self) -> None:
        self.done = True


class LocalFetch:
    """An origin fetch owned by this process, plus its subscriber fan-out."""

    def __init__(
        self,
        *,
        fetch_id: str,
        path: str,
        lang_key: str,
        conditional_etag: str | None,
        purge_gen: int,
        storage: Storage,
        settings: Settings,
        registry_key: str,
    ) -> None:
        self.fetch_id = fetch_id
        self.path = path
        self.lang_key = lang_key
        self.conditional_etag = conditional_etag
        self.purge_gen = purge_gen
        self.storage = storage
        self.settings = settings
        self.registry_key = registry_key

        self.meta = ResponseMeta()
        self.spool_size = 0
        self.completed = False
        self.failed = False
        self.detached = False  # a purge raced with this fetch
        self.committing = False  # final publish/tombstone in progress
        self.refs = 0
        self.remote_refs = 0
        self._subscribers: set[Subscriber] = set()
        self._changed = asyncio.Condition()
        self._spool_fh: Any = None
        self._spool_lock = asyncio.Lock()
        self.task: asyncio.Task | None = None
        self.blob_id: str | None = None
        # File that currently holds the (possibly still growing) body. It
        # starts as the spool and atomically becomes the blob path once the
        # Content-Length validated publication renames it.
        self.body_path: str = storage.spool_path(fetch_id)
        self.published_entry: Entry | None = None
        self.tombstone_entry: Entry | None = None
        self.not_modified = False
        self.failure: BaseException | None = None
        self._lock_fh: Any = None
        # Set once the fetch reaches a terminal state (published, tombstone
        # written, or failed). A release after this point never cancels it.
        self.terminal_event = asyncio.Event()

    # ------------------------------------------------------------ subscriber
    def add_subscriber(self) -> Subscriber:
        sub = Subscriber(self)
        self._subscribers.add(sub)
        self.refs += 1
        return sub

    def remove_subscriber(self, sub: Subscriber) -> None:
        self._subscribers.discard(sub)
        sub.close()
        self.refs -= 1

    async def _notify(self) -> None:
        async with self._changed:
            self._changed.notify_all()

    async def wait_size(self, sub: Subscriber) -> int:
        """Wait until the spool grows past this subscriber's offset."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.stall_timeout
        while True:
            # Slow-reader protection: a client that cannot keep up is
            # abandoned, but the origin download itself is unaffected. A
            # subscriber paced by the egress limiter is not slow by choice
            # and is exempt: the limiter itself must never evict readers.
            lag = self.spool_size - sub.offset
            if lag > self.settings.max_lag_bytes and not sub.egress_throttled:
                self.remove_subscriber(sub)
                raise FetchAborted("client too slow; spool lag limit exceeded")
            async with self._changed:
                if (
                    self.spool_size > sub.offset
                    or self.completed
                    or self.failed
                ):
                    return self.spool_size
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise FetchAborted("spool progress timeout")
                try:
                    await asyncio.wait_for(
                        self._changed.wait(),
                        timeout=min(1.0, remaining),
                    )
                except asyncio.TimeoutError:
                    pass

    # ------------------------------------------------------------- producer
    async def append_chunk(self, chunk: bytes) -> None:
        async with self._spool_lock:
            if self._spool_fh is None:
                self._spool_fh = open(
                    self.storage.spool_path(self.fetch_id), "ab"
                )
            await asyncio.to_thread(self._spool_fh.write, chunk)
            await asyncio.to_thread(self._spool_fh.flush)
            self.spool_size += len(chunk)
        # Readers pull from the spool file themselves; only wake their waits.
        await self._notify()

    async def fail(self, exc: BaseException) -> None:
        self.failure = exc
        self.failed = True
        await self._notify()

    async def finish_success(self) -> None:
        async with self._spool_lock:
            if self._spool_fh is not None:
                await asyncio.to_thread(self._spool_fh.close)
                self._spool_fh = None
        self.completed = True
        await self._notify()

    def has_consumers(self) -> bool:
        return bool(self._subscribers) or self.remote_refs > 0


class RemoteFollower:
    """A fetch owned by another process; consumed by polling its spool."""

    def __init__(
        self,
        *,
        fetch_id: str,
        path: str,
        lang_key: str,
        storage: Storage,
        settings: Settings,
        purge_gen: int,
        conditional_etag: str | None = None,
    ) -> None:
        self.fetch_id = fetch_id
        self.path = path
        self.lang_key = lang_key
        self.conditional_etag = conditional_etag
        self.storage = storage
        self.settings = settings
        self.purge_gen = purge_gen
        self.meta = ResponseMeta()
        self.blob_id: str | None = None
        self.not_modified = False
        self.failure: BaseException | None = None
        self._rref_path: str | None = None

    def _owner_lock_held(self) -> bool:
        key = Coordinator.key(
            self.path, self.lang_key, self.conditional_etag
        )
        return self.storage.flock_is_held(self.storage.coord_lock_path(key))

    # ---------------------------------------------------- remote ref counting
    def attach_rref(self) -> None:
        """Tell the owner process that a remote process needs this fetch."""
        d = os.path.join(self.storage.tmp_dir, f"{self.fetch_id}.rrefs")
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"{os.getpid()}.{uuid.uuid4().hex}.rref")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        self._rref_path = path

    def detach_rref(self) -> None:
        if self._rref_path:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self._rref_path)
            self._rref_path = None

    def _spool_size(self) -> int:
        path = self.storage.spool_path(self.fetch_id)
        try:
            return os.path.getsize(path)
        except FileNotFoundError:
            if self.blob_id:
                try:
                    return os.path.getsize(
                        self.storage.blob_path(self.blob_id)
                    )
                except FileNotFoundError:
                    return -1
            return -1

    async def wait_size(self, offset: int) -> int:
        """Block until more bytes are available.

        Returns the new spool size, ``-2`` when the spool was renamed into a
        completed blob, or ``-3`` when the origin answered 304.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.stall_timeout
        while True:
            size = await asyncio.to_thread(self._spool_size)
            if size < 0 and self.blob_id:
                return -2
            if size > offset:
                return size
            # Spool missing and we do not yet know the blob: the owner may
            # have just finished (hard-link publication + spool unlink).
            # Resolve the terminal blob before deciding this is a failure.
            if size < 0 and not os.path.exists(
                self.storage.spool_path(self.fetch_id)
            ):
                await self._resolve_terminal_blob()
                if self.blob_id and os.path.exists(
                    self.storage.blob_path(self.blob_id)
                ):
                    return -2
            done = self.storage.read_json(
                self.storage.done_path(self.fetch_id)
            )
            if done is not None:
                if done.get("status") == 304:
                    self.not_modified = True
                    return -3
                if done.get("status") != 200:
                    raise FetchAborted(
                        done.get("error", "origin fetch failed")
                    )
                self.blob_id = done["blob_id"]
                self._fill_meta(done)
                return -2
            fail = self.storage.read_json(
                self.storage.fail_path(self.fetch_id)
            )
            if fail is not None:
                raise FetchAborted(
                    fail.get("error", "origin fetch failed")
                )
            if not await asyncio.to_thread(self._owner_lock_held):
                # The owner released its coordination lock, so it reached a
                # terminal state. Prefer an already published blob (the
                # normal completion path) before declaring a failure.
                blob_path = self.storage.blob_path(self.fetch_id)
                if os.path.exists(blob_path):
                    self.blob_id = self.fetch_id
                    return -2
                done = self.storage.read_json(
                    self.storage.done_path(self.fetch_id)
                )
                if done is not None and done.get("status") == 200:
                    self.blob_id = done["blob_id"]
                    self._fill_meta(done)
                    return -2
                raise FetchAborted("origin fetch owner process died")
            if loop.time() > deadline:
                raise FetchAborted("remote spool progress timeout")
            await asyncio.sleep(self.settings.poll_interval)

    async def open_spool(self) -> Any:
        """Open the body, retrying through the spool->blob transition.

        Polls until one of the body files is available: the live spool while
        the owner is streaming, or the immutable blob once publication
        commits and the spool is unlinked.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.stall_timeout
        while loop.time() < deadline:
            try:
                return await asyncio.to_thread(
                    open, self.storage.spool_path(self.fetch_id), "rb"
                )
            except FileNotFoundError:
                pass
            await self._resolve_terminal_blob()
            if self.blob_id and os.path.exists(
                self.storage.blob_path(self.blob_id)
            ):
                return await asyncio.to_thread(
                    open, self.storage.blob_path(self.blob_id), "rb"
                )
            await asyncio.sleep(self.settings.poll_interval)
        raise FetchAborted("remote body never became readable")

    async def _resolve_terminal_blob(self) -> None:
        """Wait until a spool or published blob is available.

        Handles the window in which the owner has stopped writing the spool
        but has not yet (from our view) published the blob, and the case
        where the whole fetch already finished and the spool was unlinked.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.stall_timeout
        spool = self.storage.spool_path(self.fetch_id)
        blob_path = self.storage.blob_path(self.fetch_id)
        while loop.time() < deadline:
            done = self.storage.read_json(
                self.storage.done_path(self.fetch_id)
            )
            if done is not None and done.get("status") == 200:
                self.blob_id = done["blob_id"]
                self._fill_meta(done)
                return
            if os.path.exists(blob_path):
                self.blob_id = self.fetch_id
                return
            if os.path.exists(spool):
                # Spool present: caller opens it directly.
                return
            if not await asyncio.to_thread(self._owner_lock_held):
                # Owner is gone. Give the publication a short final grace.
                grace = loop.time() + 1.0
                while loop.time() < grace:
                    if os.path.exists(blob_path):
                        self.blob_id = self.fetch_id
                        return
                    done = self.storage.read_json(
                        self.storage.done_path(self.fetch_id)
                    )
                    if done is not None and done.get("status") == 200:
                        self.blob_id = done["blob_id"]
                        self._fill_meta(done)
                        return
                    await asyncio.sleep(self.settings.poll_interval)
                return
            await asyncio.sleep(self.settings.poll_interval)

    def _fill_meta(self, payload: dict) -> None:
        m = self.meta
        m.status = payload.get("status", 0)
        m.etag = payload.get("etag")
        m.content_type = payload.get("content_type")
        m.cache_control = payload.get("cache_control")
        m.vary = payload.get("vary")
        m.content_length = payload.get("content_length")
        m.headers_ready.set()


@dataclasses.dataclass
class Handle:
    """Uniform view of a local fetch or a remote follower for the app layer."""

    kind: str  # "local" | "remote"
    fetch: Any
    subscriber: Subscriber | None = None

    @property
    def meta(self) -> ResponseMeta:
        return self.fetch.meta

    @property
    def fetch_id(self) -> str:
        return self.fetch.fetch_id

    @property
    def not_modified(self) -> bool:
        return self.fetch.not_modified


class Coordinator:
    def __init__(
        self,
        settings: Settings,
        storage: Storage,
        database: Database,
        client: httpx.AsyncClient,
    ) -> None:
        self.settings = settings
        self.storage = storage
        self.db = database
        self.client = client
        self._registry: dict[str, LocalFetch] = {}
        self._registry_lock = asyncio.Lock()
        self._sweeper_task: Any = None

    async def start(self) -> None:
        # Reap artifacts of processes that died before finishing a fetch.
        # Reap artifacts of processes that died before finishing a fetch.
        # Deliberately do NOT garbage collect blobs at startup: a second
        # process opening the WAL database must not delete a blob whose
        # referencing row it has not yet observed. The periodic sweep, which
        # runs only after the database is settled, handles reclamation.
        await asyncio.to_thread(self.storage.sweep_tmp)
        await asyncio.to_thread(self.storage.sweep_ref_dirs)
        self._sweeper_task = asyncio.create_task(self._periodic_sweep())

    async def stop(self) -> None:
        if self._sweeper_task:
            self._sweeper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sweeper_task

    async def _periodic_sweep(self) -> None:

        while True:
            await asyncio.sleep(self.settings.sweep_interval)
            await asyncio.to_thread(self.storage.sweep_ref_dirs)
            await self.gc_blobs()

    # ============================================================== acquire
    @staticmethod
    def key(path: str, lang_key: str, conditional_etag: str | None) -> str:
        flag = f"cond:{conditional_etag}" if conditional_etag else "miss"
        return f"{path}|{lang_key}|{flag}"

    async def acquire(
        self,
        *,
        path: str,
        lang_key: str,
        conditional_etag: str | None,
    ) -> Handle:
        """Single-flight entry point with cross-process coalescing."""

        key = self.key(path, lang_key, conditional_etag)
        purge_gen = await self.db.get_purge_gen(path)
        deadline = time.monotonic() + self.settings.stall_timeout
        while time.monotonic() < deadline:
            # A live, successful in-process fetch can be joined directly.
            failed_local: LocalFetch | None = None
            async with self._registry_lock:
                local = self._registry.get(key)
                if local is not None and not local.detached:
                    if local.failed:
                        # We did NOT join this fetch; it was already dead when
                        # we arrived. Let its cleanup finish, then a brand new
                        # fetch below is allowed (a genuinely new request).
                        failed_local = local
                    else:
                        sub = local.add_subscriber()
                        await local.meta.headers_ready.wait()
                        if not local.failed:
                            return Handle("local", local, sub)
                        # We joined a live fetch that then failed: every
                        # subscriber of that one fetch fails together and must
                        # NOT start a redundant origin request.
                        local.remove_subscriber(sub)
                        raise local.failure or FetchAborted("fetch failed")
            if failed_local is not None:
                remaining = max(0.05, deadline - time.monotonic())
                try:
                    await asyncio.wait_for(
                        failed_local.terminal_event.wait(),
                        timeout=min(2.0, remaining),
                    )
                except asyncio.TimeoutError:
                    # The dying task is not reaching its finally block (for
                    # example it was cancelled while blocked in a thread).
                    # Take over its resources directly so the request is not
                    # held hostage by a leaked coordination flock.
                    await self._force_reap(failed_local)
                await asyncio.sleep(self.settings.poll_interval)
                continue

            fetch_id = self.storage.new_fetch_id()
            lock_timeout = max(0.05, deadline - time.monotonic())
            lock_fh = await asyncio.to_thread(
                self._wait_coord_lock, key, lock_timeout
            )
            if lock_fh is not None:
                # Double-check under the lock: another process may have
                # finished and published while we were waiting to acquire
                # the coordination lock. Never start a redundant fetch.
                if await self._entry_now_published(path, lang_key):
                    await asyncio.to_thread(
                        self._release_coord_lock, key, lock_fh
                    )
                    raise FetchSettled(
                        "representation published before lock acquisition"
                    )
                local = LocalFetch(
                    fetch_id=fetch_id,
                    path=path,
                    lang_key=lang_key,
                    conditional_etag=conditional_etag,
                    purge_gen=purge_gen,
                    storage=self.storage,
                    settings=self.settings,
                    registry_key=key,
                )
                local._lock_fh = lock_fh
                # Register the owner's subscriber BEFORE starting the task
                # so that an instant (small/fast) origin response never sees
                # zero consumers and aborts itself.
                sub = local.add_subscriber()
                async with self._registry_lock:
                    self._registry[key] = local
                local.task = asyncio.create_task(self._run_origin(local))
                await local.meta.headers_ready.wait()
                if local.failed:
                    # The new fetch died before headers. Drop our subscriber
                    # and loop: once its task releases the coord lock we take
                    # it again and retry, instead of surfacing a transient
                    # origin/coordination error to this request.
                    local.remove_subscriber(sub)
                    await local.terminal_event.wait()
                    await asyncio.sleep(self.settings.poll_interval)
                    continue
                return Handle("local", local, sub)

            # Lock held elsewhere: discover the owning fetch and follow it.
            owner_id = await self._find_owner(
                path, lang_key, conditional_etag
            )
            if owner_id is None:
                # The lock holder may have just finished and published.
                if await self._entry_now_published(path, lang_key):
                    raise FetchSettled("representation published concurrently")
                await asyncio.sleep(self.settings.poll_interval)
                continue
            follower = await self._follow(
                owner_id, path, lang_key, purge_gen, conditional_etag
            )
            if follower is not None:
                follower.attach_rref()
                return Handle("remote", follower)
            if await self._entry_now_published(path, lang_key):
                raise FetchSettled("representation published concurrently")
            await asyncio.sleep(self.settings.poll_interval)
        raise FetchAborted("could not coordinate origin fetch after retries")

    async def _force_reap(self, local: LocalFetch) -> None:
        """Release a failed fetch whose task never completed its finally.

        Cancels the task, closes its coordination lock in a worker thread,
        removes temp artifacts and drops it from the registry. Safe to call
        when the fetch has already failed; it never publishes anything.
        """
        if local.task is not None:
            # Request cancellation but do NOT await the task: it may be stuck
            # inside an uninterruptible to_thread call, and wait_for would
            # then raise CancelledError into this caller. The task becomes
            # unreferenced once we drop it from the registry.
            local.task.cancel()
        with contextlib.suppress(Exception):
            await self._cleanup_tmp(local)
        lock_fh = local._lock_fh
        if lock_fh is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    self._release_coord_lock, local.registry_key, lock_fh
                )
            local._lock_fh = None
        async with self._registry_lock:
            if self._registry.get(local.registry_key) is local:
                self._registry.pop(local.registry_key, None)
        local.terminal_event.set()

    async def _entry_now_published(self, path: str, lang_key: str) -> bool:
        """True when a fresh, usable representation now exists in the DB."""
        try:
            entry = await self.db.lookup(path, lang_key)
        except Exception:
            return False
        return entry is not None and entry.status == 200 and entry.fresh

    def _wait_coord_lock(self, key: str, timeout: float) -> Any:
        """Block (up to ``timeout``) until the coordination lock is free.

        Returns the open, exclusively locked file handle, or None on timeout.
        The handle is owned by the calling LocalFetch (never shared in a
        coordinator-wide map), so releasing one fetch can never close another
        fetch's handle.
        """
        fh = open(self.storage.coord_lock_path(key), "a+")
        # flock has no native timeout; poll on a short cadence. The held
        # window is normally tiny.
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fh
            except OSError:
                if time.monotonic() >= deadline:
                    fh.close()
                    return None
                time.sleep(self.settings.poll_interval)

    def _release_coord_lock(self, key: str, fh: Any) -> None:
        # Closing the descriptor releases the flock atomically. The lock file
        # itself is deliberately left in place: stale, unheld coord locks are
        # reaped by Storage.sweep_tmp at process startup, and removing it here
        # would require a second flock probe that can race with waiters.
        if fh is not None:
            with contextlib.suppress(OSError):
                fh.close()

    async def _find_owner(
        self,
        path: str,
        lang_key: str,
        conditional_etag: str | None,
    ) -> str | None:
        """Locate a compatible in-flight fetch owned by another process."""
        try:
            names = await asyncio.to_thread(
                os.listdir, self.storage.tmp_dir
            )
        except FileNotFoundError:
            return None
        for name in names:
            if not name.endswith(".meta.json"):
                continue
            fetch_id = name.split(".", 1)[0]
            meta = await asyncio.to_thread(
                self.storage.read_json, self.storage.meta_path(fetch_id)
            )
            if not meta:
                continue
            if (
                meta.get("path") == path
                and meta.get("lang_key") == lang_key
                and meta.get("conditional_etag") == conditional_etag
            ):
                # The owner holds the deterministic coordination lock for
                # exactly this request key while its fetch is in flight.
                coord_held = await asyncio.to_thread(
                    self.storage.flock_is_held,
                    self.storage.coord_lock_path(
                        self.key(path, lang_key, conditional_etag)
                    ),
                )
                if not coord_held:
                    continue
                return fetch_id
        return None

    async def _follow(
        self,
        fetch_id: str,
        path: str,
        lang_key: str,
        purge_gen: int,
        conditional_etag: str | None = None,
    ) -> RemoteFollower | None:
        follower = RemoteFollower(
            fetch_id=fetch_id,
            path=path,
            lang_key=lang_key,
            storage=self.storage,
            settings=self.settings,
            purge_gen=purge_gen,
            conditional_etag=conditional_etag,
        )
        try:
            deadline = time.monotonic() + self.settings.origin_timeout + 30
            while time.monotonic() < deadline:
                meta = await asyncio.to_thread(
                    self.storage.read_json,
                    self.storage.meta_path(fetch_id),
                )
                done = await asyncio.to_thread(
                    self.storage.read_json,
                    self.storage.done_path(fetch_id),
                )
                fail = await asyncio.to_thread(
                    self.storage.read_json,
                    self.storage.fail_path(fetch_id),
                )
                if fail is not None:
                    return None
                if done is not None:
                    if done.get("status") == 304:
                        follower.not_modified = True
                        follower.meta.headers_ready.set()
                        return follower
                    if done.get("status") != 200:
                        return None
                    follower.blob_id = done["blob_id"]
                    follower._fill_meta(done)
                    return follower
                if meta is not None and meta.get("headers_written"):
                    if meta.get("purge_gen", 0) < purge_gen:
                        # A purge happened after this fetch started; joining
                        # it would resurrect purged data.
                        return None
                    follower._fill_meta(meta)
                    if follower.meta.status == 404:
                        # Tombstone is written shortly; wait for the marker.
                        await asyncio.sleep(
                            self.settings.poll_interval
                        )
                        continue
                    return follower
                if not await asyncio.to_thread(follower._owner_lock_held):
                    return None
                await asyncio.sleep(
                    self.settings.poll_interval
                )
            return None
        except Exception:
            return None

    # =========================================================== origin job
    async def _run_origin(self, local: LocalFetch) -> None:
        # local._lock_fh is assigned by acquire() and owned solely by this
        # fetch; releasing it can never affect another fetch's lock handle.
        try:
            await self._refresh_remote_refs(local)
            await self._write_request_meta(local)
            headers: dict[str, str] = {}
            if local.lang_key != LANG_WILDCARD:
                headers["Accept-Language"] = local.lang_key
            if local.conditional_etag:
                headers["If-None-Match"] = local.conditional_etag
            url = self.settings.origin_base.rstrip("/") + local.path
            req = self.client.build_request("GET", url, headers=headers)
            try:
                resp = await self.client.send(req, stream=True)
            except httpx.HTTPError as exc:
                raise FetchAborted(
                    f"origin connection failed: {exc}"
                ) from exc
            try:
                self._record_headers(local, resp)
                await self._write_header_meta(local)
                local.meta.headers_ready.set()
                if resp.status_code == 304:
                    # 304/404 have no body to stream: the response headers
                    # already let waiting clients finish, so enter the
                    # non-cancellable commit phase immediately.
                    local.committing = True
                    await self._handle_304(local, resp)
                    return
                if resp.status_code == 404:
                    local.committing = True
                    await self._handle_404(local, resp)
                    return
                if resp.status_code != 200:
                    raise FetchAborted(
                        f"unsupported origin status {resp.status_code}"
                    )
                await self._stream_200(local, resp)
            finally:
                await resp.aclose()
        except BaseException as exc:  # fans out failure to subscribers
            if isinstance(exc, asyncio.CancelledError):
                exc = FetchAborted("fetch cancelled")
            local.failure = exc
            local.meta.failure = exc
            local.meta.headers_ready.set()
            await local.fail(exc)
            await self._write_fail_marker(local, str(exc))
        finally:
            # Order matters for waiters in acquire(): tear down all artifacts,
            # release the coordination lock and leave the registry BEFORE
            # signalling terminal_event, so that anything woken by the event
            # can immediately acquire the lock and start a fresh fetch. Every
            # step is guarded so a cleanup error can never leak the lock.
            with contextlib.suppress(Exception):
                await self._cleanup_tmp(local)
            lock_fh = local._lock_fh
            try:
                await asyncio.to_thread(
                    self._release_coord_lock, local.registry_key, lock_fh
                )
            finally:
                local._lock_fh = None
            async with self._registry_lock:
                if self._registry.get(local.registry_key) is local:
                    self._registry.pop(local.registry_key, None)
            local.terminal_event.set()

    async def _refresh_remote_refs(self, local: LocalFetch) -> None:
        """Count remote-process followers via their rref files."""
        d = os.path.join(self.storage.tmp_dir, f"{local.fetch_id}.rrefs")
        try:
            names = await asyncio.to_thread(os.listdir, d)
        except FileNotFoundError:
            local.remote_refs = 0
            return
        alive = 0
        for name in names:
            try:
                pid = int(name.split(".", 1)[0])
            except ValueError:
                continue
            try:
                os.kill(pid, 0)
                alive += 1
            except (ProcessLookupError, PermissionError):
                pass
        local.remote_refs = alive

    async def _write_request_meta(self, local: LocalFetch) -> None:
        coord_token = self.storage._key_token(local.registry_key)
        await asyncio.to_thread(
            self.storage.write_json_atomic,
            self.storage.meta_path(local.fetch_id),
            {
                "path": local.path,
                "lang_key": local.lang_key,
                "conditional_etag": local.conditional_etag,
                "purge_gen": local.purge_gen,
                "coord_token": coord_token,
                "headers_written": False,
            },
        )

    def _record_headers(self, local: LocalFetch, resp: httpx.Response) -> None:
        m = local.meta
        m.status = resp.status_code
        m.etag = resp.headers.get("ETag")
        m.content_type = resp.headers.get("Content-Type")
        m.cache_control = resp.headers.get("Cache-Control")
        m.vary = resp.headers.get("Vary")
        cl = resp.headers.get("Content-Length")
        m.content_length = int(cl) if cl is not None and cl.isdigit() else None

    async def _write_header_meta(self, local: LocalFetch) -> None:
        m = local.meta
        await asyncio.to_thread(
            self.storage.write_json_atomic,
            self.storage.meta_path(local.fetch_id),
            {
                "path": local.path,
                "lang_key": local.lang_key,
                "conditional_etag": local.conditional_etag,
                "purge_gen": local.purge_gen,
                "coord_token": self.storage._key_token(local.registry_key),
                "headers_written": True,
                "status": m.status,
                "etag": m.etag,
                "content_type": m.content_type,
                "cache_control": m.cache_control,
                "vary": m.vary,
                "content_length": m.content_length,
            },
        )

    async def _stream_200(
        self, local: LocalFetch, resp: httpx.Response
    ) -> None:
        expected = local.meta.content_length
        if expected is None:
            raise FetchAborted(
                "origin 200 without Content-Length is unsupported"
            )
        total = 0
        try:
            async for chunk in resp.aiter_bytes(CHUNK):
                await self._refresh_remote_refs(local)
                if local.detached:
                    raise FetchAborted("cache entry purged during fetch")
                if not local.has_consumers():
                    raise FetchAborted(
                        "all clients left; aborting origin download"
                    )
                await local.append_chunk(chunk)
                total += len(chunk)
        except httpx.HTTPError as exc:
            raise FetchAborted(
                f"origin stream interrupted: {exc}"
            ) from exc
        if total != expected:
            raise FetchAborted(
                f"Content-Length mismatch: expected {expected}, got {total}"
            )
        local.committing = True
        await self._publish_200(local, total)

    async def _publish_200(self, local: LocalFetch, total: int) -> None:
        # Re-check purge generation: an admin purge racing the download must
        # not be undone by publishing this representation afterwards.
        current_gen = await self.db.get_purge_gen(local.path)
        if current_gen != local.purge_gen or local.detached:
            local.detached = True
            raise FetchAborted("purge generation changed during fetch")
        blob_id = local.fetch_id
        spool = self.storage.spool_path(local.fetch_id)
        blob = self.storage.blob_path(blob_id)
        # Publish with a hard link instead of a rename: the spool path keeps
        # existing for the whole publication, so a reader that already opened
        # (or is about to open) the spool never hits a missing-file window.
        # Both names point at the same inode until the spool is unlinked in
        # cleanup; the blob name is what the DB row references.
        await asyncio.to_thread(os.link, spool, blob)
        # Only after the blob exists do we repoint readers at it.
        local.blob_id = blob_id
        local.body_path = blob
        m = local.meta
        stored_lang = (
            LANG_WILDCARD if not vary_is_language(m.vary) else local.lang_key
        )
        entry_id = await self.db.publish_200(
            path=local.path,
            lang_key=stored_lang,
            etag=m.etag,
            content_type=m.content_type,
            cache_control=m.cache_control,
            vary=m.vary,
            blob_id=blob_id,
            size=total,
            expires_at=expires_at(
                time.time(), m.cache_control, DEFAULT_TTL
            ),
            purge_gen=local.purge_gen,
        )
        local.published_entry = await self.db.get(entry_id)
        await asyncio.to_thread(
            self.storage.write_json_atomic,
            self.storage.done_path(local.fetch_id),
            {
                "status": 200,
                "blob_id": blob_id,
                "size": total,
                "etag": m.etag,
                "content_type": m.content_type,
                "cache_control": m.cache_control,
                "vary": m.vary,
                "content_length": total,
                "lang_key": stored_lang,
            },
        )
        await local.finish_success()
        await self.gc_blobs()

    async def _handle_304(
        self, local: LocalFetch, resp: httpx.Response
    ) -> None:
        if not local.conditional_etag:
            raise FetchAborted(
                "origin sent 304 without a conditional request"
            )
        local.committing = True
        current_gen = await self.db.get_purge_gen(local.path)
        if current_gen != local.purge_gen or local.detached:
            local.detached = True
            raise FetchAborted(
                "purge generation changed during revalidation"
            )
        entry = await self.db.lookup_representation(
            local.path, local.lang_key
        )
        if entry is None or entry.etag != local.conditional_etag:
            raise FetchAborted(
                "304 does not match a stored representation"
            )
        m = local.meta
        await self.db.touch_304(
            entry.id,
            etag=m.etag or entry.etag,
            content_type=m.content_type or entry.content_type,
            cache_control=m.cache_control or entry.cache_control,
            vary=m.vary or entry.vary,
            expires_at=expires_at(
                time.time(), m.cache_control, DEFAULT_TTL
            ),
        )
        local.published_entry = await self.db.get(entry.id)
        local.not_modified = True
        await asyncio.to_thread(
            self.storage.write_json_atomic,
            self.storage.done_path(local.fetch_id),
            {"status": 304, "entry_id": entry.id},
        )
        local.completed = True
        await local._notify()

    async def _handle_404(
        self, local: LocalFetch, resp: httpx.Response
    ) -> None:
        async for _chunk in resp.aiter_bytes(CHUNK):
            pass  # drain the (tiny) error body
        local.committing = True
        current_gen = await self.db.get_purge_gen(local.path)
        if current_gen != local.purge_gen or local.detached:
            local.detached = True
            raise FetchAborted("purge generation changed during fetch")
        m = local.meta
        stored_lang = (
            LANG_WILDCARD if not vary_is_language(m.vary) else local.lang_key
        )
        entry_id = await self.db.store_404(
            path=local.path,
            lang_key=stored_lang,
            etag=m.etag,
            content_type=m.content_type,
            cache_control=m.cache_control,
            vary=m.vary,
            expires_at=expires_at(
                time.time(), m.cache_control, DEFAULT_TTL
            ),
            purge_gen=local.purge_gen,
        )
        local.tombstone_entry = await self.db.get(entry_id)
        local.completed = True
        await asyncio.to_thread(
            self.storage.write_json_atomic,
            self.storage.done_path(local.fetch_id),
            {"status": 404, "entry_id": entry_id},
        )
        for sub in list(local._subscribers):
            sub.close()
        await local._notify()

    async def _write_fail_marker(
        self, local: LocalFetch, message: str
    ) -> None:
        with contextlib.suppress(Exception):
            await asyncio.to_thread(
                self.storage.write_json_atomic,
                self.storage.fail_path(local.fetch_id),
                {"status": 0, "error": message},
            )

    async def _cleanup_tmp(self, local: LocalFetch) -> None:
        for p in (
            self.storage.meta_path(local.fetch_id),
            self.storage.done_path(local.fetch_id),
            self.storage.fail_path(local.fetch_id),
        ):
            with contextlib.suppress(FileNotFoundError):
                await asyncio.to_thread(os.unlink, p)
        # The spool is either an unfinished download or, after a hard-link
        # publication, a second name for the blob inode. Unlinking it never
        # touches the blob name that the DB row references; readers that
        # already opened the spool keep their file descriptor.
        with contextlib.suppress(FileNotFoundError):
            await asyncio.to_thread(
                os.unlink, self.storage.spool_path(local.fetch_id)
            )
        rref_dir = os.path.join(
            self.storage.tmp_dir, f"{local.fetch_id}.rrefs"
        )
        # rmtree tolerates a non-empty or already-removed directory; every
        # filesystem call here is wrapped so cleanup can never abort the
        # finally block and leak the coordination lock.
        with contextlib.suppress(Exception):
            await asyncio.to_thread(self.storage._rmtree, rref_dir)

    # ============================================================== release
    async def release(self, handle: Handle) -> None:

        if handle.kind == "local" and handle.subscriber is not None:
            local = handle.fetch
            assert isinstance(local, LocalFetch)
            local.remove_subscriber(handle.subscriber)
            if local.committing:
                # The fetch has entered its non-cancellable final phase
                # (200 publish / 304 touch / 404 tombstone). Let it finish
                # instead of cancelling a response another client may use.
                await local.terminal_event.wait()
                return
            if (
                not local.has_consumers()
                and local.task
                and not local.completed
            ):
                # Nobody (local or remote) needs this download anymore, and
                # it has not entered the non-cancellable commit phase.
                local.task.cancel()
        elif handle.kind == "remote":
            rf = handle.fetch
            assert isinstance(rf, RemoteFollower)
            await asyncio.to_thread(rf.detach_rref)

    # ============================================================== purge/gc
    async def purge_path(self, path: str) -> int:
        gen = await self.db.deactivate_path(path)
        async with self._registry_lock:
            for local in self._registry.values():
                if local.path == path:
                    local.detached = True
                    await local._notify()
        await self.gc_blobs()
        return gen

    async def gc_blobs(self) -> None:
        """Delete blobs that no active DB row references and no reader uses."""
        referenced = await self.db.blob_ids_referenced()
        try:
            on_disk = await asyncio.to_thread(
                os.listdir, self.storage.blobs_dir
            )
        except FileNotFoundError:
            return
        for blob_id in on_disk:
            if blob_id in referenced:
                continue
            if await asyncio.to_thread(
                self.storage.blob_has_refs, blob_id
            ):
                continue
            # Never collect a blob whose owning fetch is still in flight in
            # another process: its DB row is only inserted once publication
            # commits, so until then it legitimately has no row yet.
            if await asyncio.to_thread(self._fetch_in_flight, blob_id):
                continue
            # Short grace window covering the hard-link -> DB-commit gap and
            # cross-process WAL visibility of the referencing row.
            try:
                age = time.time() - await asyncio.to_thread(
                    os.path.getmtime, self.storage.blob_path(blob_id)
                )
            except FileNotFoundError:
                continue
            if age < BLOB_GC_GRACE_SECONDS:
                continue
            # Second, fresh confirmation that no active row references it:
            # guards against a single stale/incomplete reference snapshot.
            if blob_id in await self.db.blob_ids_referenced():
                continue
            with contextlib.suppress(FileNotFoundError):
                await asyncio.to_thread(
                    self.storage.delete_blob, blob_id
                )

    def _fetch_in_flight(self, fetch_id: str) -> bool:
        """True while this fetch's spool file still exists.

        A blob under publication shares its id with the fetch; the spool
        (hard-linked to the blob) is only unlinked once the owning task has
        fully finished, so a present spool means publication may still be
        committing and the blob must not be garbage collected.
        """
        return os.path.exists(self.storage.spool_path(fetch_id))
