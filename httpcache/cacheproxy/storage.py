"""On-disk layout and low level file helpers for the shared cache.

Layout under ``cache_dir``::

    meta.db                    SQLite metadata (WAL)
    blobs/<blob_id>            immutable, fully validated response bodies
    tmp/<fetch_id>.lock        fcntl lock held for the whole lifetime of a
                               fetch; its existence + lock state also lets
                               other processes detect dead owners
    tmp/<fetch_id>.spool       body being downloaded (renamed into blobs/
                               on success; the rename is atomic on one fs)
    tmp/<fetch_id>.meta.json   request/response header information
    tmp/<fetch_id>.done        completion marker (json with blob name/status)
    tmp/<fetch_id>.fail        failure marker (json with error message)
    refs/<blob_id>/<pid>.ref   per-process reader reference; a blob with a
                               ref or a live spool reader is never deleted

Every published blob is immutable and content addressed, so readers always
observe a complete, validated body. Deletion only ever removes blobs that no
process holds a ref for, which makes killing a process safe for the other
processes that are still streaming a file.
"""
from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import time
import uuid
from contextlib import contextmanager, suppress
from typing import Iterator

SUBDIR_BLOBS = "blobs"
SUBDIR_TMP = "tmp"
SUBDIR_REFS = "refs"
DB_FILENAME = "meta.db"


class Storage:
    def __init__(self, cache_dir: str) -> None:
        self.cache_dir = os.path.abspath(cache_dir)
        self.blobs_dir = os.path.join(self.cache_dir, SUBDIR_BLOBS)
        self.tmp_dir = os.path.join(self.cache_dir, SUBDIR_TMP)
        self.refs_dir = os.path.join(self.cache_dir, SUBDIR_REFS)
        for d in (self.cache_dir, self.blobs_dir, self.tmp_dir, self.refs_dir):
            os.makedirs(d, exist_ok=True)

    # ------------------------------------------------------------------ paths
    def db_path(self) -> str:
        return os.path.join(self.cache_dir, DB_FILENAME)

    @staticmethod
    def new_fetch_id() -> str:
        return uuid.uuid4().hex

    def blob_path(self, blob_id: str) -> str:
        return os.path.join(self.blobs_dir, blob_id)

    def lock_path(self, fetch_id: str) -> str:
        return os.path.join(self.tmp_dir, f"{fetch_id}.lock")

    def spool_path(self, fetch_id: str) -> str:
        return os.path.join(self.tmp_dir, f"{fetch_id}.spool")

    def meta_path(self, fetch_id: str) -> str:
        return os.path.join(self.tmp_dir, f"{fetch_id}.meta.json")

    def done_path(self, fetch_id: str) -> str:
        return os.path.join(self.tmp_dir, f"{fetch_id}.done")

    def fail_path(self, fetch_id: str) -> str:
        return os.path.join(self.tmp_dir, f"{fetch_id}.fail")

    @staticmethod
    def _key_token(key: str) -> str:
        """Deterministic, filesystem-safe token for a coordination key."""
        return hashlib.sha256(key.encode("utf-8")).hexdigest()

    def coord_lock_path(self, key: str) -> str:
        """Stable lock path all processes contend on for the same request."""
        return os.path.join(self.tmp_dir, f"coord-{self._key_token(key)}.lock")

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
    def fetch_lock(self, fetch_id: str, blocking: bool = True) -> Iterator[bool]:
        """Hold an flock for the lifetime of a fetch.

        ``blocking=False`` yields False immediately when another process owns
        the lock. The lock file is kept (not unlinked) while locked so that
        waiters can poll its state; the owner removes auxiliary files when
        finishing, and dead owners are reaped at startup / sweep time.
        """
        path = self.lock_path(fetch_id)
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
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()

    def lock_is_held(self, fetch_id: str) -> bool:
        """Best-effort check whether the owner process still holds the lock."""
        return self.flock_is_held(self.lock_path(fetch_id))

    @staticmethod
    def flock_is_held(path: str) -> bool:
        """True when an exclusive flock on ``path`` is currently held."""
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

    # ----------------------------------------------------------- blob refcount
    def _ref_dir(self, blob_id: str) -> str:
        return os.path.join(self.refs_dir, blob_id)

    def acquire_blob_ref(self, blob_id: str) -> str:
        """Register that this process is streaming ``blob_id`` to a client."""
        d = self._ref_dir(blob_id)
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

    def blob_has_refs(self, blob_id: str) -> bool:
        d = self._ref_dir(blob_id)
        try:
            names = os.listdir(d)
        except FileNotFoundError:
            return False
        return any(n.endswith(".ref") for n in names)

    def delete_blob(self, blob_id: str) -> bool:
        """Delete an unreferenced blob. Returns True when deleted."""
        if self.blob_has_refs(blob_id):
            return False
        try:
            os.unlink(self.blob_path(blob_id))
        except FileNotFoundError:
            pass
        d = self._ref_dir(blob_id)
        try:
            os.rmdir(d)
        except OSError:
            pass
        return True

    # ------------------------------------------------------------- maintenance
    def sweep_tmp(self) -> None:
        """Remove temp artifacts whose owning process is gone.

        Runs at process startup. A coordination lock that is still flock-held
        belongs to a live process; the request meta of in-flight fetches
        records the same coord token so their artifacts can be preserved.
        Everything else (including atomic-write ``.tmp.`` leftovers and
        half-downloaded spools of dead owners) is reaped.
        """
        try:
            entries = os.listdir(self.tmp_dir)
        except FileNotFoundError:
            return

        live_tokens: set[str] = set()
        for name in entries:
            if name.startswith("coord-") and name.endswith(".lock"):
                path = os.path.join(self.tmp_dir, name)
                if self.flock_is_held(path):
                    live_tokens.add(
                        name[len("coord-"): -len(".lock")]
                    )
                else:
                    with suppress(FileNotFoundError):
                        os.unlink(path)

        for name in entries:
            path = os.path.join(self.tmp_dir, name)
            # rref directories: keep only when their fetch is still live.
            if os.path.isdir(path):
                if name.endswith(".rrefs"):
                    fetch_id = name[: -len(".rrefs")]
                    if self._meta_coord_token(fetch_id) in live_tokens:
                        continue
                    self._rmtree(path)
                continue
            # Atomic-write leftovers are orphaned once they are old enough
            # to certainly belong to a dead writer; a live process's atomic
            # rename completes in milliseconds, so a young .tmp file may
            # still be mid-rename in another process and must survive.
            if ".tmp." in name:
                try:
                    age = time.time() - os.path.getmtime(path)
                except FileNotFoundError:
                    continue
                if age >= 2.0:
                    with suppress(FileNotFoundError):
                        os.unlink(path)
                continue
            if name.endswith(".meta.json"):
                fetch_id = name.split(".", 1)[0]
                if self._meta_coord_token(fetch_id) in live_tokens:
                    continue
            with suppress(FileNotFoundError):
                os.unlink(path)

    def _meta_coord_token(self, fetch_id: str) -> str | None:
        meta = self.read_json(self.meta_path(fetch_id))
        if not meta:
            return None
        return meta.get("coord_token")

    @staticmethod
    def _rmtree(path: str) -> None:
        import shutil

        with suppress(FileNotFoundError):
            shutil.rmtree(path)

    def sweep_ref_dirs(self) -> None:
        """Drop empty ref directories and refs whose process is dead."""
        try:
            blob_ids = os.listdir(self.refs_dir)
        except FileNotFoundError:
            return
        for blob_id in blob_ids:
            d = self._ref_dir(blob_id)
            try:
                names = os.listdir(d)
            except FileNotFoundError:
                continue
            for name in names:
                try:
                    pid = int(name.split(".", 1)[0])
                except ValueError:
                    continue
                if not _pid_alive(pid):
                    try:
                        os.unlink(os.path.join(d, name))
                    except FileNotFoundError:
                        pass
            try:
                os.rmdir(d)
            except OSError:
                pass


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
