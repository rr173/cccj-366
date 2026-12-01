"""SQLite metadata for the offline release channel.

The release database is intentionally separate from the ordinary cache
database: it has its own durability story (rollback journal,
``synchronous=FULL``) and may be opened by several web processes sharing one
directory. All multi-statement mutations run inside ``BEGIN IMMEDIATE``
transactions and are additionally ordered by the storage-level global flock
taken in :mod:`cacheproxy.release`, so cross-process decisions about quota
and the current version are serialized end to end.
"""
from __future__ import annotations

import contextlib
import sqlite3
import time
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS releases (
    id              TEXT PRIMARY KEY,
    request_json    TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    state           TEXT NOT NULL,           -- succeeded | failed
    current_seq     INTEGER,                 -- set when it went live
    error           TEXT,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS versions (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    release_id      TEXT NOT NULL,
    published_at    REAL NOT NULL,
    superseded_at   REAL
);
CREATE TABLE IF NOT EXISTS release_files (
    release_id      TEXT NOT NULL,
    name            TEXT NOT NULL,
    origin_path     TEXT NOT NULL,
    size            INTEGER NOT NULL,
    sha256          TEXT NOT NULL,
    ord             INTEGER NOT NULL,
    PRIMARY KEY (release_id, name)
);
CREATE TABLE IF NOT EXISTS blobs (
    sha256          TEXT PRIMARY KEY,
    size            INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS body_refs (
    sha256          TEXT NOT NULL,
    kind            TEXT NOT NULL,           -- version | reservation
    key             TEXT NOT NULL,           -- version seq or release id
    size            INTEGER NOT NULL,
    PRIMARY KEY (sha256, kind, key)
);
CREATE TABLE IF NOT EXISTS sessions (
    session_id      TEXT PRIMARY KEY,
    seq             INTEGER NOT NULL,
    created_at      REAL NOT NULL,
    last_used_at    REAL NOT NULL,
    expires_at      REAL NOT NULL,
    state           TEXT NOT NULL            -- open | closed | expired
);
-- Batched deployment plans (see cacheproxy/deploy.py). Plans pin one version
-- seq and retain its bodies through ordinary body_refs rows of kind 'plan'.
CREATE TABLE IF NOT EXISTS deploy_plans (
    plan_id                 TEXT PRIMARY KEY,
    seq                     INTEGER NOT NULL,  -- version pinned at creation
    batches_json            TEXT NOT NULL,     -- [[device_id, ...], ...]
    max_concurrent          INTEGER NOT NULL,
    download_permit_seconds REAL NOT NULL,
    state           TEXT NOT NULL,   -- active | stopping | succeeded | failed
    current_batch   INTEGER NOT NULL,
    stop_reason     TEXT,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    finished_at     REAL
);
CREATE TABLE IF NOT EXISTS deploy_jobs (
    job_id           TEXT PRIMARY KEY,
    plan_id          TEXT NOT NULL,
    device_id        TEXT NOT NULL,
    batch_index      INTEGER NOT NULL,
    request_id       TEXT NOT NULL UNIQUE,  -- claim idempotency key
    state            TEXT NOT NULL,
        -- leased | permitted | succeeded | failed | expired | aborted
    download_deadline REAL NOT NULL,
    outcome          TEXT,                  -- success | failure once reported
    outcome_detail   TEXT,
    created_at       REAL NOT NULL,
    updated_at       REAL NOT NULL,
    permitted_at     REAL,
    finished_at      REAL
);
CREATE INDEX IF NOT EXISTS idx_versions_current
    ON versions (superseded_at);
CREATE INDEX IF NOT EXISTS idx_files_release
    ON release_files (release_id);
CREATE INDEX IF NOT EXISTS idx_body_refs ON body_refs (sha256);
CREATE INDEX IF NOT EXISTS idx_sessions_state ON sessions (state, expires_at);
CREATE INDEX IF NOT EXISTS idx_deploy_jobs_plan_state
    ON deploy_jobs (plan_id, state);
CREATE INDEX IF NOT EXISTS idx_deploy_jobs_device
    ON deploy_jobs (plan_id, device_id);
"""


@dataclass(frozen=True)
class ReleaseRow:
    id: str
    request_json: str
    request_hash: str
    state: str
    current_seq: int | None
    error: str | None
    created_at: float
    updated_at: float


@dataclass(frozen=True)
class FileSpec:
    name: str
    origin_path: str
    size: int
    sha256: str


@dataclass(frozen=True)
class SessionRow:
    session_id: str
    seq: int
    created_at: float
    last_used_at: float
    expires_at: float
    state: str


@dataclass(frozen=True)
class DeployPlanRow:
    plan_id: str
    seq: int
    batches_json: str
    max_concurrent: int
    download_permit_seconds: float
    state: str  # active | stopping | succeeded | failed
    current_batch: int
    stop_reason: str | None
    created_at: float
    updated_at: float
    finished_at: float | None


@dataclass(frozen=True)
class DeployJobRow:
    job_id: str
    plan_id: str
    device_id: str
    batch_index: int
    request_id: str
    # leased | permitted | succeeded | failed | expired | aborted
    state: str
    download_deadline: float
    outcome: str | None
    outcome_detail: str | None
    created_at: float
    updated_at: float
    permitted_at: float | None
    finished_at: float | None


class ReleaseDatabase:
    def __init__(self, db_path: str) -> None:
        self._conn = sqlite3.connect(
            db_path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        mode = self._conn.execute(
            "PRAGMA journal_mode=DELETE"
        ).fetchone()[0]
        if str(mode).lower() != "delete":
            self._conn.execute("PRAGMA journal_mode=DELETE")
        self._conn.executescript(SCHEMA)
        self._conn.execute(
            "SELECT count(*) FROM releases"
        ).fetchone()

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._conn.close()

    # ============================================================ releases
    def get_release(self, release_id: str) -> ReleaseRow | None:
        row = self._conn.execute(
            "SELECT * FROM releases WHERE id = ?", (release_id,)
        ).fetchone()
        return self._release(row) if row else None

    @staticmethod
    def _release(row: sqlite3.Row) -> ReleaseRow:
        return ReleaseRow(
            id=row["id"],
            request_json=row["request_json"],
            request_hash=row["request_hash"],
            state=row["state"],
            current_seq=row["current_seq"],
            error=row["error"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def insert_release(
        self, release_id: str, request_json: str, request_hash: str
    ) -> None:
        now = time.time()
        self._conn.execute(
            "INSERT INTO releases(id, request_json, request_hash, state, "
            "created_at, updated_at) VALUES (?, ?, ?, 'failed', ?, ?)",
            (release_id, request_json, request_hash, now, now),
        )

    def mark_release_failed(self, release_id: str, error: str) -> None:
        self._conn.execute(
            "UPDATE releases SET state='failed', error=?, updated_at=? "
            "WHERE id=?",
            (error, time.time(), release_id),
        )

    def mark_release_succeeded(
        self, release_id: str, seq: int
    ) -> None:
        self._conn.execute(
            "UPDATE releases SET state='succeeded', current_seq=?, "
            "error=NULL, updated_at=? WHERE id=?",
            (seq, time.time(), release_id),
        )

    # ============================================================ versions
    def current_version(self) -> sqlite3.Row | None:
        return self._conn.execute(
            "SELECT * FROM versions WHERE superseded_at IS NULL "
            "ORDER BY seq DESC LIMIT 1"
        ).fetchone()

    def get_version(self, seq: int) -> sqlite3.Row | None:
        return self._conn.execute(
            "SELECT * FROM versions WHERE seq = ?", (seq,)
        ).fetchone()

    def live_versions(self) -> list[int]:
        """Versions that are either current or still pinned by a session."""
        rows = self._conn.execute(
            "SELECT DISTINCT v.seq FROM versions v "
            "LEFT JOIN sessions s ON s.seq = v.seq "
            "AND s.state = 'open' AND s.expires_at > ? "
            "WHERE v.superseded_at IS NULL OR s.session_id IS NOT NULL",
            (time.time(),),
        ).fetchall()
        return [r["seq"] for r in rows]

    def insert_version(self, release_id: str) -> int:
        now = time.time()
        cur = self._conn.execute(
            "INSERT INTO versions(release_id, published_at) VALUES (?, ?)",
            (release_id, now),
        )
        return int(cur.lastrowid)

    def supersede_previous(self, new_seq: int) -> None:
        self._conn.execute(
            "UPDATE versions SET superseded_at=? "
            "WHERE seq != ? AND superseded_at IS NULL",
            (time.time(), new_seq),
        )

    # =============================================================== files
    def insert_files(
        self, release_id: str, files: list[FileSpec]
    ) -> None:
        self._conn.executemany(
            "INSERT INTO release_files(release_id, name, origin_path, "
            "size, sha256, ord) VALUES (?, ?, ?, ?, ?, ?)",
            [
                (
                    release_id,
                    f.name,
                    f.origin_path,
                    f.size,
                    f.sha256,
                    i,
                )
                for i, f in enumerate(files)
            ],
        )

    def files_for_release(self, release_id: str) -> list[FileSpec]:
        rows = self._conn.execute(
            "SELECT name, origin_path, size, sha256 FROM release_files "
            "WHERE release_id=? ORDER BY ord",
            (release_id,),
        ).fetchall()
        return [
            FileSpec(
                name=r["name"],
                origin_path=r["origin_path"],
                size=r["size"],
                sha256=r["sha256"],
            )
            for r in rows
        ]

    def lookup_file(self, seq: int, name: str) -> FileSpec | None:
        row = self._conn.execute(
            "SELECT f.name, f.origin_path, f.size, f.sha256 "
            "FROM versions v JOIN release_files f "
            "ON f.release_id = v.release_id "
            "WHERE v.seq = ? AND f.name = ?",
            (seq, name),
        ).fetchone()
        if row is None:
            return None
        return FileSpec(
            name=row["name"],
            origin_path=row["origin_path"],
            size=row["size"],
            sha256=row["sha256"],
        )

    def manifest_for_version(self, seq: int) -> list[FileSpec]:
        rows = self._conn.execute(
            "SELECT f.name, f.origin_path, f.size, f.sha256 "
            "FROM versions v JOIN release_files f "
            "ON f.release_id = v.release_id "
            "WHERE v.seq = ? ORDER BY f.ord",
            (seq,),
        ).fetchall()
        return [
            FileSpec(
                name=r["name"],
                origin_path=r["origin_path"],
                size=r["size"],
                sha256=r["sha256"],
            )
            for r in rows
        ]

    # ========================================================= blob ledger
    def blob_known(self, sha256: str) -> bool:
        return self._conn.execute(
            "SELECT 1 FROM blobs WHERE sha256=?", (sha256,)
        ).fetchone() is not None

    def upsert_blob(self, sha256: str, size: int) -> None:
        self._conn.execute(
            "INSERT INTO blobs(sha256, size) VALUES (?, ?) "
            "ON CONFLICT(sha256) DO UPDATE SET size=excluded.size",
            (sha256, size),
        )

    def add_body_ref(
        self, sha256: str, kind: str, key: str, size: int
    ) -> None:
        self._conn.execute(
            "INSERT OR IGNORE INTO body_refs(sha256, kind, key, size) "
            "VALUES (?, ?, ?, ?)",
            (sha256, kind, key, size),
        )

    def remove_body_refs(self, kind: str, key: str) -> None:
        self._conn.execute(
            "DELETE FROM body_refs WHERE kind=? AND key=?", (kind, key)
        )

    def reservation_shas(self, release_id: str) -> set[str]:
        rows = self._conn.execute(
            "SELECT sha256 FROM body_refs WHERE kind='reservation' AND key=?",
            (release_id,),
        ).fetchall()
        return {r["sha256"] for r in rows}

    def quota_used(self) -> int:
        """Total bytes currently charged against the release budget.

        One row per distinct (sha, owner) pair; identical bodies shared by
        several versions or preparations are charged only once.
        """
        row = self._conn.execute(
            "SELECT COALESCE(SUM(size), 0) AS used FROM ("
            "SELECT sha256, MAX(size) AS size FROM body_refs GROUP BY sha256)"
        ).fetchone()
        return int(row["used"])

    def begin_immediate(self) -> None:
        self._conn.execute("BEGIN IMMEDIATE")

    def commit(self) -> None:
        self._conn.execute("COMMIT")

    def rollback(self) -> None:
        # Autocommit mode means a failed statement may already have ended the
        # transaction; ROLLBACK without an active txn would itself raise.
        if self._conn.in_transaction:
            self._conn.execute("ROLLBACK")

    # ============================================================= sessions
    def create_session(
        self,
        session_id: str,
        seq: int,
        now: float,
        expires_at: float,
    ) -> None:
        self._conn.execute(
            "INSERT INTO sessions(session_id, seq, created_at, "
            "last_used_at, expires_at, state) VALUES (?, ?, ?, ?, ?, 'open')",
            (session_id, seq, now, now, expires_at),
        )

    def get_session(self, session_id: str) -> SessionRow | None:
        row = self._conn.execute(
            "SELECT * FROM sessions WHERE session_id=?", (session_id,)
        ).fetchone()
        if row is None:
            return None
        return SessionRow(
            session_id=row["session_id"],
            seq=row["seq"],
            created_at=row["created_at"],
            last_used_at=row["last_used_at"],
            expires_at=row["expires_at"],
            state=row["state"],
        )

    def touch_session(self, session_id: str, expires_at: float) -> None:
        self._conn.execute(
            "UPDATE sessions SET last_used_at=?, expires_at=? "
            "WHERE session_id=?",
            (time.time(), expires_at, session_id),
        )

    def close_session(self, session_id: str) -> None:
        self._conn.execute(
            "UPDATE sessions SET state='closed' WHERE session_id=?",
            (session_id,),
        )

    def expire_due_sessions(self, now: float) -> int:
        cur = self._conn.execute(
            "UPDATE sessions SET state='expired' "
            "WHERE state='open' AND expires_at <= ?",
            (now,),
        )
        return cur.rowcount

    # ======================================================= deploy plans
    def insert_deploy_plan(
        self,
        plan_id: str,
        seq: int,
        batches_json: str,
        max_concurrent: int,
        download_permit_seconds: float,
        now: float,
    ) -> None:
        self._conn.execute(
            "INSERT INTO deploy_plans(plan_id, seq, batches_json, "
            "max_concurrent, download_permit_seconds, state, current_batch, "
            "created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, 'active', 0, ?, ?)",
            (
                plan_id,
                seq,
                batches_json,
                max_concurrent,
                download_permit_seconds,
                now,
                now,
            ),
        )

    def get_deploy_plan(self, plan_id: str) -> DeployPlanRow | None:
        row = self._conn.execute(
            "SELECT * FROM deploy_plans WHERE plan_id = ?", (plan_id,)
        ).fetchone()
        return self._deploy_plan(row) if row else None

    def list_deploy_plans(self) -> list[DeployPlanRow]:
        rows = self._conn.execute(
            "SELECT * FROM deploy_plans ORDER BY created_at, plan_id"
        ).fetchall()
        return [self._deploy_plan(r) for r in rows]

    def running_deploy_plan_id(self) -> str | None:
        """A plan that still blocks new plans: issuing jobs or settling."""
        row = self._conn.execute(
            "SELECT plan_id FROM deploy_plans "
            "WHERE state IN ('active', 'stopping') "
            "ORDER BY created_at LIMIT 1"
        ).fetchone()
        return row["plan_id"] if row else None

    @staticmethod
    def _deploy_plan(row: sqlite3.Row) -> DeployPlanRow:
        return DeployPlanRow(
            plan_id=row["plan_id"],
            seq=row["seq"],
            batches_json=row["batches_json"],
            max_concurrent=row["max_concurrent"],
            download_permit_seconds=row["download_permit_seconds"],
            state=row["state"],
            current_batch=row["current_batch"],
            stop_reason=row["stop_reason"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            finished_at=row["finished_at"],
        )

    def advance_deploy_plan(
        self, plan_id: str, current_batch: int, now: float
    ) -> None:
        self._conn.execute(
            "UPDATE deploy_plans SET current_batch=?, updated_at=? "
            "WHERE plan_id=?",
            (current_batch, now, plan_id),
        )

    def stop_deploy_plan(self, plan_id: str, reason: str, now: float) -> None:
        """Record the first install failure: the plan stops issuing jobs."""
        self._conn.execute(
            "UPDATE deploy_plans SET state='stopping', stop_reason=?, "
            "updated_at=? WHERE plan_id=?",
            (reason, now, plan_id),
        )

    def settle_deploy_plan_failed(self, plan_id: str, now: float) -> None:
        """All permitted jobs reported; the stopped plan is fully settled."""
        self._conn.execute(
            "UPDATE deploy_plans SET state='failed', finished_at=?, "
            "updated_at=? WHERE plan_id=?",
            (now, now, plan_id),
        )

    def succeed_deploy_plan(self, plan_id: str, now: float) -> None:
        self._conn.execute(
            "UPDATE deploy_plans SET state='succeeded', finished_at=?, "
            "updated_at=? WHERE plan_id=?",
            (now, now, plan_id),
        )

    # ========================================================= deploy jobs
    def insert_deploy_job(
        self,
        job_id: str,
        plan_id: str,
        device_id: str,
        batch_index: int,
        request_id: str,
        download_deadline: float,
        now: float,
    ) -> None:
        self._conn.execute(
            "INSERT INTO deploy_jobs(job_id, plan_id, device_id, "
            "batch_index, request_id, state, download_deadline, created_at, "
            "updated_at) VALUES (?, ?, ?, ?, ?, 'leased', ?, ?, ?)",
            (
                job_id,
                plan_id,
                device_id,
                batch_index,
                request_id,
                download_deadline,
                now,
                now,
            ),
        )

    def get_deploy_job(self, job_id: str) -> DeployJobRow | None:
        row = self._conn.execute(
            "SELECT * FROM deploy_jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        return self._deploy_job(row) if row else None

    def get_deploy_job_by_request(
        self, request_id: str
    ) -> DeployJobRow | None:
        row = self._conn.execute(
            "SELECT * FROM deploy_jobs WHERE request_id = ?", (request_id,)
        ).fetchone()
        return self._deploy_job(row) if row else None

    @staticmethod
    def _deploy_job(row: sqlite3.Row) -> DeployJobRow:
        return DeployJobRow(
            job_id=row["job_id"],
            plan_id=row["plan_id"],
            device_id=row["device_id"],
            batch_index=row["batch_index"],
            request_id=row["request_id"],
            state=row["state"],
            download_deadline=row["download_deadline"],
            outcome=row["outcome"],
            outcome_detail=row["outcome_detail"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            permitted_at=row["permitted_at"],
            finished_at=row["finished_at"],
        )

    def permit_deploy_job(self, job_id: str, now: float) -> None:
        self._conn.execute(
            "UPDATE deploy_jobs SET state='permitted', permitted_at=?, "
            "updated_at=? WHERE job_id=? AND state='leased'",
            (now, now, job_id),
        )

    def finish_deploy_job(
        self,
        job_id: str,
        state: str,
        outcome: str,
        detail: str | None,
        now: float,
    ) -> None:
        self._conn.execute(
            "UPDATE deploy_jobs SET state=?, outcome=?, outcome_detail=?, "
            "finished_at=?, updated_at=? WHERE job_id=?",
            (state, outcome, detail, now, now, job_id),
        )

    def abort_leased_deploy_jobs(self, plan_id: str, now: float) -> int:
        """Plan stopped: leased (never permitted) jobs can no longer run."""
        cur = self._conn.execute(
            "UPDATE deploy_jobs SET state='aborted', updated_at=? "
            "WHERE plan_id=? AND state='leased'",
            (now, plan_id),
        )
        return cur.rowcount

    def expire_due_deploy_jobs(self, now: float) -> int:
        """Release the concurrency slot of leased jobs past their deadline."""
        cur = self._conn.execute(
            "UPDATE deploy_jobs SET state='expired', updated_at=? "
            "WHERE state='leased' AND download_deadline <= ?",
            (now, now),
        )
        return cur.rowcount

    def count_active_deploy_jobs(self, plan_id: str) -> int:
        """Concurrency slots in use: leased (unexpired) plus permitted."""
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM deploy_jobs "
            "WHERE plan_id=? AND state IN ('leased', 'permitted')",
            (plan_id,),
        ).fetchone()
        return int(row["n"])

    def count_permitted_deploy_jobs(self, plan_id: str) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM deploy_jobs "
            "WHERE plan_id=? AND state='permitted'",
            (plan_id,),
        ).fetchone()
        return int(row["n"])

    def active_deploy_job_for_device(
        self, plan_id: str, device_id: str
    ) -> DeployJobRow | None:
        row = self._conn.execute(
            "SELECT * FROM deploy_jobs WHERE plan_id=? AND device_id=? "
            "AND state IN ('leased', 'permitted') LIMIT 1",
            (plan_id, device_id),
        ).fetchone()
        return self._deploy_job(row) if row else None

    def device_has_success(self, plan_id: str, device_id: str) -> bool:
        return (
            self._conn.execute(
                "SELECT 1 FROM deploy_jobs WHERE plan_id=? AND device_id=? "
                "AND state='succeeded' LIMIT 1",
                (plan_id, device_id),
            ).fetchone()
            is not None
        )

    def succeeded_devices(self, plan_id: str) -> set[str]:
        rows = self._conn.execute(
            "SELECT DISTINCT device_id FROM deploy_jobs "
            "WHERE plan_id=? AND state='succeeded'",
            (plan_id,),
        ).fetchall()
        return {r["device_id"] for r in rows}

    def jobs_for_plan(self, plan_id: str) -> list[DeployJobRow]:
        rows = self._conn.execute(
            "SELECT * FROM deploy_jobs WHERE plan_id=? ORDER BY rowid",
            (plan_id,),
        ).fetchall()
        return [self._deploy_job(r) for r in rows]

    # ======================================================= reclamation
    def prune_unreferenced_blobs(self, storage) -> list[str]:
        """Delete blobs without any body_ref and without a live reader ref.

        Must run while the caller holds the storage global flock and inside a
        write transaction. Returns the sha256 values removed.
        """
        referenced = {
            r["sha256"]
            for r in self._conn.execute(
                "SELECT DISTINCT sha256 FROM body_refs"
            ).fetchall()
        }
        removed: list[str] = []
        for sha in storage.list_blob_shas():
            if sha in referenced:
                continue
            if storage.blob_has_refs(sha):
                continue
            if storage.delete_blob(sha):
                removed.append(sha)
                self._conn.execute(
                    "DELETE FROM blobs WHERE sha256=?", (sha,)
                )
        return removed

    def garbage_versions(self) -> list[int]:
        """Superseded versions no live/open session depends on."""
        rows = self._conn.execute(
            "SELECT v.seq FROM versions v "
            "WHERE v.superseded_at IS NOT NULL AND NOT EXISTS ("
            "SELECT 1 FROM sessions s WHERE s.seq = v.seq "
            "AND s.state = 'open' AND s.expires_at > ?)",
            (time.time(),),
        ).fetchall()
        return [r["seq"] for r in rows]
