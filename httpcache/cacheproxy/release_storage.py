"""On-disk layout and file/lock helpers for the offline release channel.

The channel lives entirely under ``<cache_dir>/release`` and shares nothing
with the ordinary HTTP cache except the parent directory, so an admin purge
or ordinary-cache garbage collection can never touch release bodies::

    release/
      meta.db                release SQLite metadata (journal-mode DELETE)
      blobs/<sha256>         immutable, fully validated bodies (dedup by hash)
      spools/<sha256>.spool  body being prepared (reserved at full size)
      spools/<sha256>.part   download-in-progress marker (pid inside)
      locks/global.lock      serializes reservations, commits and GC
      locks/rel-<id>.lock    one advisory lock per release id (idempotency)
      locks/sha-<hash>.lock  one advisory lock per body preparation
      refs/<sha256>/<pid>.<uuid>.ref
                             reader reference; a referenced blob is never
                             deleted, even across a hard process crash
      refs/dl/<pid>.<uuid>.ref
                             download marker that keeps a whole session's
                             version alive while a transfer is in flight

Every blob is immutable and content addressed, so readers always observe a
complete, validated body. Locks are advisory ``flock`` objects kept on disk:
a process killed while holding one releases the kernel lock automatically,
which is exactly the property crash recovery relies on.
"""
from __future__ import annotations

import errno
import fcntl
import json
import os
import uuid
from contextlib import contextmanager, suppress
from typing import Iterator

SUBDIR_ROOT = "release"
SUBDIR_BLOBS = "blobs"
SUBDIR_SPOOLS = "spools"
SUBDIR_LOCKS = "locks"
SUBDIR_REFS = "refs"
DB_FILENAME = "meta.db"
GLOBAL_LOCK = "global.lock"


class ReleaseStorage:
    def __init__(self, cache_dir: str) -> None:
        self.root = os.path.join(os.path.abspath(cache_dir), SUBDIR_ROOT)
        self.blobs_dir = os.path.join(self.root, SUBDIR_BLOBS)
        self.spools_dir = os.path.join(self.root, SUBDIR_SPOOLS)
        self.locks_dir = os.path.join(self.root, SUBDIR_LOCKS)
        self.refs_dir = os.path.join(self.root, SUBDIR_REFS)
        for d in (
            self.root,
            self.blobs_dir,
            self.spools_dir,
            self.locks_dir,
            self.refs_dir,
        ):
            os.makedirs(d, exist_ok=True)

    # ------------------------------------------------------------------ paths
    def db_path(self) -> str:
        return os.path.join(self.root, DB_FILENAME)

    def blob_path(self, sha256: str) -> str:
        return os.path.join(self.blobs_dir, sha256)

    def spool_path(self, sha256: str) -> str:
        return os.path.join(self.spools_dir, f"{sha256}.spool")

    def part_path(self, sha256: str) -> str:
        return os.path.join(self.spools_dir, f"{sha256}.part")

    def global_lock_path(self) -> str:
        return os.path.join(self.locks_dir, GLOBAL_LOCK)

    def release_lock_path(self, release_id: str) -> str:
        return os.path.join(self.locks_dir, f"rel-{release_id}.lock")

    def sha_lock_path(self, sha256: str) -> str:
        return os.path.join(self.locks_dir, f"sha-{sha256}.lock")

    # ------------------------------------------------------------- json files
    @staticmethod
    def write_json_atomic(path: str, payload: dict) -> None:
        tmp = f"{path}.tmp.{os.getpid()}.{uuid.uuid4().hex}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)

    @staticmethod
    def read_json(path: str) -> dict | None:
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            return None

    # ------------------------------------------------------------- file locks
    @contextmanager
    def flock_path(
        self, path: str, blocking: bool = True
    ) -> Iterator[bool]:
        """Hold an exclusive flock on ``path`` for the context lifetime.

        ``blocking=False`` yields False immediately when the lock is held by
        another (live) process. A killed owner releases the kernel lock, so
        the next acquirer never waits on a dead process.
        """
        fh = open(path, "a+")
        try:
            flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
            try:
                fcntl.flock(fh.fileno(), flags)
            except OSError as exc:
                if exc.errno in (errno.EACCES, errno.EAGAIN):
                    yield False
                    return
                raise
            yield True
        finally:
            with suppress(OSError):
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            fh.close()

    @contextmanager
    def global_lock(self) -> Iterator[None]:
        """Serializes quota reservations, version commits and GC system-wide."""
        with self.flock_path(self.global_lock_path()) as acquired:
            assert acquired
            yield

    @contextmanager
    def release_lock(self, release_id: str) -> Iterator[None]:
        """One writer per release id; the core of the idempotency guarantee."""
        with self.flock_path(self.release_lock_path(release_id)) as acquired:
            assert acquired
            yield

    @contextmanager
    def sha_lock(self, sha256: str, blocking: bool = True) -> Iterator[bool]:
        with self.flock_path(self.sha_lock_path(sha256), blocking) as got:
            yield got

    def lock_is_held(self, path: str) -> bool:
        try:
            fh = open(path, "a+")
        except FileNotFoundError:
            return False
        try:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EACCES, errno.EAGAIN):
                    return True
                raise
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            return False
        finally:
            fh.close()

    # ------------------------------------------------------------- blob refs
    def _ref_dir(self, sha256: str) -> str:
        return os.path.join(self.refs_dir, sha256)

    def acquire_blob_ref(self, sha256: str) -> str:
        """Register that this process is streaming ``sha256`` to a client."""
        d = self._ref_dir(sha256)
        os.makedirs(d, exist_ok=True)
        ref = os.path.join(d, f"{os.getpid()}.{uuid.uuid4().hex}.ref")
        fd = os.open(ref, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        return ref

    def release_blob_ref(self, ref: str) -> None:
        try:
            os.unlink(ref)
        except FileNotFoundError:
            pass

    def blob_has_refs(self, sha256: str) -> bool:
        d = self._ref_dir(sha256)
        try:
            names = os.listdir(d)
        except FileNotFoundError:
            return False
        return any(n.endswith(".ref") for n in names)

    def acquire_download_ref(self) -> str:
        """Process-level marker for an in-flight install pickup.

        Kept in a flat directory so sweeps can tell live from dead processes
        in one pass. A live download ref blocks version pruning for the whole
        process while it streams, and per-blob refs additionally pin the exact
        files being read.
        """
        os.makedirs(self.refs_dir, exist_ok=True)
        ref = os.path.join(
            self.refs_dir, "dl", f"{os.getpid()}.{uuid.uuid4().hex}.ref"
        )
        os.makedirs(os.path.dirname(ref), exist_ok=True)
        fd = os.open(ref, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        return ref

    def release_download_ref(self, ref: str) -> None:
        try:
            os.unlink(ref)
        except FileNotFoundError:
            pass

    def delete_blob(self, sha256: str) -> bool:
        """Delete an unreferenced blob. Returns True when deleted."""
        if self.blob_has_refs(sha256):
            return False
        try:
            os.unlink(self.blob_path(sha256))
        except FileNotFoundError:
            pass
        d = self._ref_dir(sha256)
        try:
            os.rmdir(d)
        except OSError:
            pass
        return True

    def blob_exists(self, sha256: str) -> bool:
        return os.path.exists(self.blob_path(sha256))

    def blob_size(self, sha256: str) -> int:
        try:
            return os.path.getsize(self.blob_path(sha256))
        except FileNotFoundError:
            return -1

    # ------------------------------------------------------------- maintenance
    def list_spool_shas(self) -> list[str]:
        try:
            names = os.listdir(self.spools_dir)
        except FileNotFoundError:
            return []
        return [
            n[: -len(".spool")]
            for n in names
            if n.endswith(".spool") and ".tmp." not in n
        ]

    def list_blob_shas(self) -> list[str]:
        try:
            return [
                n
                for n in os.listdir(self.blobs_dir)
                if ".tmp." not in n
            ]
        except FileNotFoundError:
            return []

    def write_part_marker(self, sha256: str) -> None:
        self.write_json_atomic(
            self.part_path(sha256), {"pid": os.getpid()}
        )

    def part_owner_pid(self, sha256: str) -> int | None:
        payload = self.read_json(self.part_path(sha256))
        if not payload:
            return None
        try:
            return int(payload.get("pid"))
        except (TypeError, ValueError):
            return None

    def remove_preparation(self, sha256: str) -> None:
        for p in (self.spool_path(sha256), self.part_path(sha256)):
            with suppress(FileNotFoundError):
                os.unlink(p)

    def sweep_dead_refs(self) -> None:
        """Remove refs whose owning process no longer exists."""
        try:
            entries = os.listdir(self.refs_dir)
        except FileNotFoundError:
            return
        for name in entries:
            path = os.path.join(self.refs_dir, name)
            if os.path.isdir(path):
                if name == "dl":
                    self._sweep_ref_files(path)
                    continue
                self._sweep_ref_files(path)
                try:
                    os.rmdir(path)
                except OSError:
                    pass

    @staticmethod
    def _sweep_ref_files(directory: str) -> None:
        try:
            names = os.listdir(directory)
        except FileNotFoundError:
            return
        for name in names:
            if not name.endswith(".ref"):
                continue
            try:
                pid = int(name.split(".", 1)[0])
            except ValueError:
                continue
            if not _pid_alive(pid):
                with suppress(FileNotFoundError):
                    os.unlink(os.path.join(directory, name))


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
