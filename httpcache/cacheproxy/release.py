"""Offline release channel: preparation, atomic cut-over, install sessions.

Guarantees implemented here (see README "Offline release channel"):

* A publish only goes live after *every* manifest body has been downloaded
  from the origin, length checked and SHA-256 verified, and only when the
  current version still equals the request's ``expected_current``. Any other
  outcome leaves the live version untouched and marks the request failed so
  the identical request can be retried later.
* A release id is bound to exactly one request payload. A repeated, already
  successful request returns the original success result forever; a repeated
  failed request retries once its preconditions hold again.
* Install sessions pin one version sequence. New sessions see the new
  version after a cut-over; old sessions keep reading the old one. Closing a
  session or letting it expire rejects new pickups immediately while already
  streaming downloads complete, because every stream holds a per-blob ref.
* Bodies are content addressed and deduplicated; the quota ledger charges
  each distinct SHA-256 once and also charges unfinished spools at their full
  manifest size. A global flock makes sure two processes never promise the
  same free space twice.
* A SIGKILL mid-preparation or mid-cut-over releases every flock in the
  kernel. Startup and periodic sweeps reclaim orphaned spools/reservations
  and dead reader refs while published versions and live sessions survive.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import re
import time
import uuid
from dataclasses import dataclass

import httpx

from .config import Settings
from .egress import EgressScheduler
from .release_db import FileSpec, ReleaseDatabase
from .release_storage import ReleaseStorage

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
# release_id is embedded in a lock file name, so only filesystem-safe tokens
# are accepted (no separators, dots or control characters).
RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")
READ_CHUNK_DEFAULT = 64 * 1024


class PublishError(RuntimeError):
    """Preparation/validation failure; the live version is never affected."""

    def __init__(self, message: str, *, status: int = 422) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class PublishResult:
    release_id: str
    seq: int
    published_at: float
    files: tuple[FileSpec, ...]
    replayed: bool


def canonical_request_hash(
    expected_current: int | None, files: list[FileSpec]
) -> str:
    payload = {
        "expected_current": expected_current,
        "files": [
            {
                "name": f.name,
                "origin_path": f.origin_path,
                "size": f.size,
                "sha256": f.sha256,
            }
            for f in files
        ],
    }
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def validate_manifest(raw_files: list[dict]) -> list[FileSpec]:
    if not isinstance(raw_files, list) or not raw_files:
        raise PublishError("manifest must contain at least one file")
    specs: list[FileSpec] = []
    seen: set[str] = set()
    for item in raw_files:
        if not isinstance(item, dict):
            raise PublishError("each manifest entry must be an object")
        name = item.get("name")
        origin_path = item.get("origin_path")
        size = item.get("size")
        sha = item.get("sha256")
        if not isinstance(name, str) or not name.strip() or "\x00" in name:
            raise PublishError(f"invalid logical file name: {name!r}")
        if name in seen:
            raise PublishError(f"duplicate logical file name: {name!r}")
        if (
            not isinstance(origin_path, str)
            or not origin_path.startswith("/")
            or "\x00" in origin_path
        ):
            raise PublishError(
                f"origin_path must be an absolute path: {origin_path!r}"
            )
        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise PublishError(f"invalid size for {name!r}")
        if not isinstance(sha, str) or not SHA256_RE.fullmatch(sha.lower()):
            raise PublishError(f"invalid sha256 for {name!r}")
        seen.add(name)
        specs.append(
            FileSpec(
                name=name,
                origin_path=origin_path,
                size=size,
                sha256=sha.lower(),
            )
        )
    return specs


class ReleaseManager:
    def __init__(
        self, settings: Settings, scheduler: EgressScheduler | None = None
    ) -> None:
        self.settings = settings
        self.storage = ReleaseStorage(settings.cache_dir)
        self.db = ReleaseDatabase(self.storage.db_path())
        # Shared egress scheduler; install pickups are charged per session.
        self.scheduler = (
            scheduler if scheduler is not None else EgressScheduler.disabled()
        )
        # Process-level serialization; cross-process serialization is the
        # storage global flock. Every blocking call runs in a worker thread.
        self._lock = asyncio.Lock()
        self._origin = httpx.Client(
            base_url=settings.origin_base,
            timeout=httpx.Timeout(settings.origin_timeout),
            follow_redirects=False,
        )
        self._sweeper: asyncio.Task | None = None

    # ------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        await asyncio.to_thread(self.storage.sweep_dead_refs)
        await asyncio.to_thread(self.recover)
        self._sweeper = asyncio.create_task(self._periodic_sweep())

    async def stop(self) -> None:
        if self._sweeper is not None:
            self._sweeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sweeper
        await asyncio.to_thread(self._origin.close)
        await asyncio.to_thread(self.db.close)

    async def _periodic_sweep(self) -> None:
        while True:
            await asyncio.sleep(self.settings.release_sweep_interval)
            with contextlib.suppress(Exception):
                await asyncio.to_thread(self.storage.sweep_dead_refs)
                await asyncio.to_thread(self.recover)

    # ============================================================== publish
    async def publish(
        self,
        release_id: str,
        expected_current: int | None,
        raw_files: list[dict],
    ) -> PublishResult:
        if (
            not isinstance(release_id, str)
            or not RELEASE_ID_RE.fullmatch(release_id)
        ):
            raise PublishError(
                "release_id must be 1-128 chars of [A-Za-z0-9_-], "
                "starting with a letter or digit"
            )
        if expected_current is not None and (
            not isinstance(expected_current, int)
            or isinstance(expected_current, bool)
            or expected_current < 1
        ):
            raise PublishError(
                "expected_current must be null or a positive version seq"
            )
        files = validate_manifest(raw_files)
        request_hash = canonical_request_hash(expected_current, files)
        request_json = json.dumps(
            {
                "expected_current": expected_current,
                "files": [f.__dict__ for f in files],
            },
            sort_keys=True,
        )

        async with self._lock:
            return await asyncio.to_thread(
                self._publish_locked,
                release_id,
                expected_current,
                files,
                request_hash,
                request_json,
            )

    def _publish_locked(
        self,
        release_id: str,
        expected_current: int | None,
        files: list[FileSpec],
        request_hash: str,
        request_json: str,
    ) -> PublishResult:
        # One writer per release id across all processes. Inside this flock
        # the idempotency checks and state transitions are stable.
        with self.storage.release_lock(release_id):
            existing = self.db.get_release(release_id)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise PublishError(
                        f"release_id {release_id!r} is already bound to a "
                        "different request payload",
                        status=409,
                    )
                if existing.state == "succeeded":
                    return self._success_result(release_id, replayed=True)

            try:
                self._reserve(release_id, expected_current, files,
                              request_hash, request_json, existing)
                self._prepare_bodies(files)
                return self._commit_cutover(
                    release_id, expected_current, files
                )
            except PublishError:
                self._fail(release_id, str(_current_exc()))
                raise
            except Exception as exc:  # noqa: BLE001 - never break live version
                self._fail(release_id, f"unexpected error: {exc}")
                raise PublishError(str(exc), status=500) from exc

    def _reserve(
        self,
        release_id: str,
        expected_current: int | None,
        files: list[FileSpec],
        request_hash: str,
        request_json: str,
        existing,
    ) -> None:
        """Quota reservation under the global flock and a write txn."""
        distinct: dict[str, int] = {}
        for f in files:
            distinct.setdefault(f.sha256, f.size)

        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                current = self.db.current_version()
                current_seq = current["seq"] if current is not None else None
                if current_seq != expected_current:
                    self.db.rollback()
                    raise PublishError(
                        "current version is "
                        f"{current_seq if current_seq is not None else 'null'}"
                        f", expected {expected_current}; nothing changed",
                        status=409,
                    )
                if existing is None:
                    self.db.insert_release(
                        release_id, request_json, request_hash
                    )
                else:
                    # Retry of a failed attempt: drop its previous ledger
                    # entries and manifest rows before reserving anew.
                    self.db.remove_body_refs("reservation", release_id)
                    self.db._conn.execute(
                        "DELETE FROM release_files WHERE release_id=?",
                        (release_id,),
                    )
                self.db.insert_files(release_id, files)

                already_charged = {
                    r["sha256"]
                    for r in self.db._conn.execute(
                        "SELECT DISTINCT sha256 FROM body_refs"
                    ).fetchall()
                }
                used = self.db.quota_used()
                needed = sum(
                    size
                    for sha, size in distinct.items()
                    if sha not in already_charged
                )
                if used + needed > self.settings.release_body_limit:
                    self.db.rollback()
                    raise PublishError(
                        f"release body quota exhausted: need {needed} more "
                        f"bytes, used {used}, limit "
                        f"{self.settings.release_body_limit}",
                        status=507,
                    )
                for sha, size in distinct.items():
                    if sha not in already_charged:
                        self.db.add_body_ref(
                            sha, "reservation", release_id, size
                        )
                self.db.commit()
            except PublishError:
                raise
            except Exception:
                self.db.rollback()
                raise

    def _prepare_bodies(self, files: list[FileSpec]) -> None:
        """Download/verify every distinct body before any cut-over.

        Bodies land in content-addressed spools and are hard-linked into the
        blob directory only after length and SHA-256 both validate, so a
        failure can never publish a partial body.
        """
        distinct: dict[str, FileSpec] = {}
        for f in files:
            distinct.setdefault(f.sha256, f)

        for sha, spec in distinct.items():
            with self.storage.sha_lock(sha):
                if self.db.blob_known(sha) and self.storage.blob_exists(sha):
                    if self.storage.blob_size(sha) != spec.size:
                        raise PublishError(
                            f"stored body {sha[:12]} has wrong size",
                            status=500,
                        )
                    continue
                # A spool left by a dead process may exist; the part marker
                # records its owner. Never reuse bytes we cannot prove.
                owner = self.storage.part_owner_pid(sha)
                if owner is not None and not _pid_alive(owner):
                    self.storage.remove_preparation(sha)
                self._download_and_verify(spec)

    def _download_and_verify(self, spec: FileSpec) -> None:
        spool = self.storage.spool_path(spec.sha256)
        tmp = f"{spool}.tmp.{os.getpid()}.{uuid.uuid4().hex}"
        self.storage.write_part_marker(spec.sha256)
        hasher = hashlib.sha256()
        total = 0
        try:
            with self._origin.stream("GET", spec.origin_path) as resp:
                if resp.status_code != 200:
                    raise PublishError(
                        f"origin {spec.origin_path} answered "
                        f"{resp.status_code}",
                        status=502,
                    )
                with open(tmp, "wb") as fh:
                    for chunk in resp.iter_bytes(
                        self.settings.release_chunk_size
                    ):
                        fh.write(chunk)
                        hasher.update(chunk)
                        total += len(chunk)
                        if total > spec.size:
                            raise PublishError(
                                f"{spec.name}: body larger than manifest "
                                f"size {spec.size}",
                                status=502,
                            )
            if total != spec.size:
                raise PublishError(
                    f"{spec.name}: expected {spec.size} bytes, got {total}",
                    status=502,
                )
            digest = hasher.hexdigest()
            if digest != spec.sha256:
                raise PublishError(
                    f"{spec.name}: sha256 mismatch "
                    f"(manifest {spec.sha256[:12]}..., actual "
                    f"{digest[:12]}...)",
                    status=502,
                )
            os.replace(tmp, spool)
            _fsync_dir(self.storage.spools_dir)
            blob = self.storage.blob_path(spec.sha256)
            # Hard link: the spool name keeps existing through publication
            # and any reader opening either name gets the same validated
            # inode. The spool is removed after the cut-over commits. If a
            # validated blob already exists (an orphan of an earlier attempt
            # with the same content hash) it is identical content: drop our
            # duplicate spool name and keep the canonical blob.
            try:
                os.link(spool, blob)
                _fsync_dir(self.storage.blobs_dir)
            except FileExistsError:
                if self.storage.blob_size(spec.sha256) != spec.size:
                    raise PublishError(
                        f"existing body {spec.sha256[:12]} has an "
                        "unexpected size",
                        status=500,
                    )
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(spool)
        except httpx.HTTPError as exc:
            raise PublishError(
                f"origin fetch failed for {spec.origin_path}: {exc}",
                status=502,
            ) from exc
        finally:
            with contextlib.suppress(FileNotFoundError):
                if os.path.exists(tmp):
                    os.unlink(tmp)

    def _commit_cutover(
        self,
        release_id: str,
        expected_current: int | None,
        files: list[FileSpec],
    ) -> PublishResult:
        """The single atomic switch of the current version."""
        distinct = {f.sha256: f.size for f in files}
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                current = self.db.current_version()
                current_seq = current["seq"] if current is not None else None
                if current_seq != expected_current:
                    self.db.rollback()
                    raise PublishError(
                        "current version changed during preparation; "
                        "the published version is untouched",
                        status=409,
                    )
                # Every body must be present on disk before we point a
                # version row at it.
                for sha, size in distinct.items():
                    if not self.storage.blob_exists(sha):
                        self.db.rollback()
                        raise PublishError(
                            f"validated body {sha[:12]} vanished before "
                            "cut-over",
                            status=500,
                        )
                    self.db.upsert_blob(sha, size)

                seq = self.db.insert_version(release_id)
                self.db.supersede_previous(seq)
                for sha, size in distinct.items():
                    self.db.add_body_ref(
                        sha, "version", str(seq), size
                    )
                self.db.remove_body_refs("reservation", release_id)
                self.db.mark_release_succeeded(release_id, seq)
                self.db.commit()
            except PublishError:
                raise
            except Exception:
                self.db.rollback()
                raise

        # Spools are now second names of published blob inodes.
        for sha in distinct:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self.storage.spool_path(sha))
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self.storage.part_path(sha))
        self._gc_locked()
        return self._success_result(release_id, replayed=False)

    def _success_result(
        self, release_id: str, *, replayed: bool
    ) -> PublishResult:
        row = self.db.get_release(release_id)
        assert row is not None and row.current_seq is not None
        version = self.db.get_version(row.current_seq)
        assert version is not None
        files = tuple(self.db.files_for_release(release_id))
        return PublishResult(
            release_id=release_id,
            seq=row.current_seq,
            published_at=version["published_at"],
            files=files,
            replayed=replayed,
        )

    def _fail(self, release_id: str, message: str) -> None:
        with contextlib.suppress(Exception):
            with self.storage.global_lock():
                self.db.begin_immediate()
                try:
                    self.db.mark_release_failed(release_id, message)
                    shas = self.db.reservation_shas(release_id)
                    for sha in shas:
                        if not self.db.blob_known(sha):
                            self.storage.remove_preparation(sha)
                    self.db.remove_body_refs("reservation", release_id)
                    # A preparation may have hard-linked a validated blob
                    # just before failing; drop any blob no ref points at so
                    # the budget frees immediately rather than at next sweep.
                    self.db.prune_unreferenced_blobs(self.storage)
                    self.db.commit()
                except Exception:
                    self.db.rollback()
                    raise

    # ============================================================= sessions
    async def open_session(self) -> dict:
        async with self._lock:
            return await asyncio.to_thread(self._open_session_locked)

    def _open_session_locked(self) -> dict:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                self.db.expire_due_sessions(now)
                current = self.db.current_version()
                if current is None:
                    self.db.rollback()
                    raise PublishError(
                        "no release version has been published yet",
                        status=409,
                    )
                seq = current["seq"]
                session_id = uuid.uuid4().hex
                expires_at = now + self.settings.release_session_ttl
                self.db.create_session(session_id, seq, now, expires_at)
                manifest = self.db.manifest_for_version(seq)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        return {
            "session_id": session_id,
            "seq": seq,
            "expires_at": expires_at,
            "manifest": [_file_dict(f) for f in manifest],
        }

    async def close_session(self, session_id: str) -> bool:
        async with self._lock:
            found = await asyncio.to_thread(
                self._close_session_locked, session_id
            )
        await asyncio.to_thread(self._gc_locked)
        return found

    def _close_session_locked(self, session_id: str) -> bool:
        with self.storage.global_lock():
            row = self.db.get_session(session_id)
            if row is None:
                return False
            self.db.close_session(session_id)
        return True

    async def pickup(self, session_id: str, name: str, range_header: str | None):
        """Resolve a pickup to (spec, stream context). Never touches origin."""
        async with self._lock:
            resolved = await asyncio.to_thread(
                self._resolve_pickup, session_id, name
            )
        spec, seq = resolved
        start, end = _parse_range(range_header, spec.size)
        return spec, seq, start, end

    def _resolve_pickup(
        self, session_id: str, name: str
    ) -> tuple[FileSpec, int]:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                row = self.db.get_session(session_id)
                if row is None:
                    self.db.rollback()
                    raise PublishError("unknown install session", status=404)
                if row.state != "open" or row.expires_at <= now:
                    if row.state == "open":
                        self.db.expire_due_sessions(now)
                    self.db.commit()
                    raise PublishError(
                        "install session is closed or expired", status=410
                    )
                spec = self.db.lookup_file(row.seq, name)
                if spec is None:
                    self.db.rollback()
                    raise PublishError(
                        f"file {name!r} is not in this session's manifest",
                        status=404,
                    )
                if not self.storage.blob_exists(spec.sha256):
                    self.db.rollback()
                    raise PublishError(
                        "pinned version body is unavailable", status=410
                    )
                self.db.touch_session(
                    session_id, now + self.settings.release_session_ttl
                )
                seq = row.seq
                self.db.commit()
            except PublishError:
                raise
            except Exception:
                self.db.rollback()
                raise
        return spec, seq

    def stream_blob(
        self,
        spec: FileSpec,
        start: int,
        end: int,
        session_id: str | None = None,
    ):
        """Async generator yielding the requested byte span with refs held.

        A per-blob reader ref and a process download ref are acquired before
        the first byte and released in ``finally``, so a cut-over/GC sweep
        can never remove the inode while bytes are in flight.

        When the shared egress limiter is enabled the stream is paced against
        the install class budget under one scheduling slot per install
        session: concurrent pickups of the same session (even across
        processes) share a single slot. A pickup that started before its
        session was closed keeps the session's slot until it completes.
        """
        inner = _stream_release_blob(self.storage, spec, start, end)
        if session_id is not None and self.scheduler.enabled:
            return self.scheduler.throttled_stream(
                "release", session_id, inner
            )
        return inner

    # ===================================================== quota / recovery
    def _preparation_is_live(self, sha: str) -> bool:
        """True while a process may still be writing this body.

        Either the content lock is flock-held (the kernel releases it on
        process death) or the ``.part`` marker names a still-running pid.
        Requiring both signals to be negative before reaping makes a periodic
        sweep safe against preparations that are in progress in another
        process, including this one's own.
        """
        if self.storage.lock_is_held(self.storage.sha_lock_path(sha)):
            return True
        owner = self.storage.part_owner_pid(sha)
        return owner is not None and _pid_alive(owner)

    def quota(self) -> dict:
        with self.storage.global_lock():
            used = self.db.quota_used()
        limit = self.settings.release_body_limit
        return {
            "limit": limit,
            "used": used,
            "available": max(0, limit - used),
        }

    def recover(self) -> None:
        """Startup/periodic crash recovery and quota reclamation."""
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                now = time.time()
                self.db.expire_due_sessions(now)

                # 1) Orphaned preparations: reservation rows whose owning
                #    release process no longer holds its flock (SIGKILL
                #    released it in the kernel), plus on-disk spools that no
                #    reservation references at all.
                keys = [
                    r["key"]
                    for r in self.db._conn.execute(
                        "SELECT DISTINCT key FROM body_refs "
                        "WHERE kind='reservation'"
                    ).fetchall()
                ]
                for release_id in keys:
                    held = self.storage.lock_is_held(
                        self.storage.release_lock_path(release_id)
                    )
                    if held:
                        continue
                    # The release writer is gone. Reap only bodies nobody is
                    # still preparing and that never became published blobs.
                    for sha in self.db.reservation_shas(release_id):
                        if not self.db.blob_known(sha) and not (
                            self._preparation_is_live(sha)
                        ):
                            self.storage.remove_preparation(sha)
                    self.db.remove_body_refs("reservation", release_id)

                for sha in self.storage.list_spool_shas():
                    if self._preparation_is_live(sha):
                        # Another (or this) process is actively writing this
                        # spool; never touch it.
                        continue
                    if self.db.blob_known(sha):
                        # The blob is published; this spool is only a
                        # redundant second name for the same inode (left over
                        # when a process died between commit and spool unlink).
                        # Drop the extra name; the blob itself stays.
                        with contextlib.suppress(FileNotFoundError):
                            os.unlink(self.storage.spool_path(sha))
                        with contextlib.suppress(FileNotFoundError):
                            os.unlink(self.storage.part_path(sha))
                    else:
                        self.storage.remove_preparation(sha)

                # 2) Atomic-write leftovers from DEAD owners only. A live
                #    process keeps its .tmp download open and holds the sha
                #    lock, so an in-progress temp file must survive sweeps.
                #    A live atomic rename (e.g. the .part marker) completes
                #    in milliseconds, so a leftover young enough to be
                #    mid-rename in another process is never reaped either.
                for name in os.listdir(self.storage.spools_dir):
                    if ".tmp." not in name:
                        continue
                    tmp_path = os.path.join(self.storage.spools_dir, name)
                    try:
                        age = time.time() - os.path.getmtime(tmp_path)
                    except FileNotFoundError:
                        continue
                    if age < 2.0:
                        continue
                    # Temp names are "<sha>.spool.tmp.<pid>.<uuid>".
                    head = name.split(".spool.tmp.", 1)[0]
                    if self._preparation_is_live(head):
                        continue
                    with contextlib.suppress(FileNotFoundError):
                        os.unlink(tmp_path)
                    # Drop the orphan's owner marker too.
                    if not self._preparation_is_live(head):
                        with contextlib.suppress(FileNotFoundError):
                            os.unlink(self.storage.part_path(head))

                # 3) Drop versions nobody depends on, then their exclusive
                #    bodies; the quota frees as soon as refs disappear.
                for seq in self.db.garbage_versions():
                    self.db.remove_body_refs("version", str(seq))
                self.db.prune_unreferenced_blobs(self.storage)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise

    def _gc_locked(self) -> None:
        with self.storage.global_lock():
            self.db.begin_immediate()
            try:
                self.db.expire_due_sessions(time.time())
                for seq in self.db.garbage_versions():
                    self.db.remove_body_refs("version", str(seq))
                self.db.prune_unreferenced_blobs(self.storage)
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise


# ----------------------------------------------------------------- helpers
async def _stream_release_blob(
    storage: ReleaseStorage,
    spec: FileSpec,
    start: int,
    end: int,
):
    blob_ref = storage.acquire_blob_ref(spec.sha256)
    dl_ref = storage.acquire_download_ref()
    delivered = 0
    remaining = end - start + 1
    try:
        path = storage.blob_path(spec.sha256)
        fh = await asyncio.to_thread(open, path, "rb")
        try:
            await asyncio.to_thread(fh.seek, start)
            while remaining > 0:
                chunk = await asyncio.to_thread(
                    fh.read, min(READ_CHUNK_DEFAULT, remaining)
                )
                if not chunk:
                    raise PublishError(
                        "release body truncated mid-transfer", status=500
                    )
                remaining -= len(chunk)
                delivered += len(chunk)
                yield chunk
        finally:
            await asyncio.to_thread(fh.close)
    finally:
        storage.release_blob_ref(blob_ref)
        storage.release_download_ref(dl_ref)
    expected = end - start + 1
    if delivered != expected:  # pragma: no cover - guarded above
        raise PublishError("release transfer length mismatch", status=500)


def _parse_range(
    range_header: str | None, size: int
) -> tuple[int, int]:
    if not range_header:
        return 0, size - 1
    m = re.fullmatch(r"bytes=(\d+)-(\d*)", range_header.strip())
    if not m:
        raise PublishError(f"unsupported Range header: {range_header!r}",
                           status=416)
    start = int(m.group(1))
    end_raw = m.group(2)
    end = int(end_raw) if end_raw else size - 1
    if start >= size or end >= size or start > end:
        raise PublishError("range not satisfiable", status=416)
    return start, end


def _file_dict(f: FileSpec) -> dict:
    return {
        "name": f.name,
        "origin_path": f.origin_path,
        "size": f.size,
        "sha256": f.sha256,
    }


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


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


def _current_exc() -> BaseException:
    import sys

    exc = sys.exc_info()[1]
    return exc if exc is not None else RuntimeError("publish failed")
