"""SQLite metadata for cached responses.

The database stores response metadata (status, headers, ETag, freshness, the
blob file name) while response bodies live as immutable, content-addressed
files on disk. One long-lived connection is used per process: opening fresh
connections against a WAL database whose previous owner was SIGKILLed can
briefly observe an empty table through a stale shared-memory index, whereas a
single boot-validated connection keeps a consistent view for the process
lifetime. Access is serialized with an asyncio lock and run in worker threads.
"""
from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import time
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS responses (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    path            TEXT NOT NULL,
    lang_key        TEXT NOT NULL,
    status          INTEGER NOT NULL,
    etag            TEXT,
    content_type    TEXT,
    cache_control   TEXT,
    vary            TEXT,
    blob_id         TEXT,
    size            INTEGER,
    stored_at       REAL NOT NULL,
    expires_at      REAL NOT NULL,
    active          INTEGER NOT NULL DEFAULT 1,
    purge_gen       INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_lookup
    ON responses (path, lang_key, active);
CREATE INDEX IF NOT EXISTS idx_blob ON responses (blob_id);
CREATE TABLE IF NOT EXISTS purges (
    path        TEXT PRIMARY KEY,
    purge_gen   INTEGER NOT NULL,
    purged_at   REAL NOT NULL
);
"""


@dataclass(frozen=True)
class Entry:
    id: int
    path: str
    lang_key: str
    status: int
    etag: str | None
    content_type: str | None
    cache_control: str | None
    vary: str | None
    blob_id: str | None
    size: int | None
    stored_at: float
    expires_at: float
    active: bool
    purge_gen: int

    @property
    def fresh(self) -> bool:
        return self.expires_at > time.time()

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "Entry":
        return cls(
            id=row["id"],
            path=row["path"],
            lang_key=row["lang_key"],
            status=row["status"],
            etag=row["etag"],
            content_type=row["content_type"],
            cache_control=row["cache_control"],
            vary=row["vary"],
            blob_id=row["blob_id"],
            size=row["size"],
            stored_at=row["stored_at"],
            expires_at=row["expires_at"],
            active=bool(row["active"]),
            purge_gen=row["purge_gen"],
        )


class Database:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._lock = asyncio.Lock()
        self._conn = self._connect()
        # Set the journal mode once, explicitly observing the result. A mode
        # switch out of WAL performs a checkpoint; doing it before the schema
        # script avoids racing crash recovery on the first business read.
        mode = self._conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
        if str(mode).lower() != "delete":
            # Retry once if the switch could not complete immediately.
            self._conn.execute("PRAGMA journal_mode=DELETE")
        self._conn.executescript(SCHEMA)
        # Force any hot-journal rollback to settle now, deterministically.
        self._conn.execute("SELECT count(*) FROM responses").fetchone()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,
            isolation_level=None,  # autocommit; explicit BEGIN/COMMIT instead
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._conn.close()

    async def _run(self, fn, *args, **kwargs):
        async with self._lock:
            return await asyncio.to_thread(fn, *args, **kwargs)

    # ------------------------------------------------------------- lookups
    def _lookup_active(self, path: str, lang_key: str) -> Entry | None:
        now = time.time()
        row = self._conn.execute(
            """
            SELECT r.* FROM responses AS r
            WHERE r.path = ? AND r.lang_key = ? AND r.active = 1
              AND r.purge_gen = COALESCE(
                  (SELECT MAX(purge_gen) FROM purges
                    WHERE purges.path = r.path), 0)
            ORDER BY r.id DESC LIMIT 1
            """,
            (path, lang_key),
        ).fetchone()
        if row is None:
            return None
        # 404 tombstones whose freshness lifetime is over are dropped so
        # that the next request goes back to the origin immediately.
        entry = Entry.from_row(row)
        if entry.status == 404 and entry.expires_at <= now:
            return None
        return entry

    async def lookup(self, path: str, lang_key: str) -> Entry | None:
        return await self._run(self._lookup_active, path, lang_key)

    def _lookup_any_representation(self, path: str, lang_key: str) -> Entry | None:
        """Find a usable representation, global first, then language specific.

        Global entries (vary does not include Accept-Language) use lang_key
        '*' and must win over per-language representations when both exist.
        """
        for candidate in ("*", lang_key):
            row = self._conn.execute(
                """
                SELECT r.* FROM responses AS r
                WHERE r.path = ? AND r.lang_key = ? AND r.active = 1
                  AND r.status = 200
                  AND r.purge_gen = COALESCE(
                      (SELECT MAX(purge_gen) FROM purges
                        WHERE purges.path = r.path), 0)
                ORDER BY r.id DESC LIMIT 1
                """,
                (path, candidate),
            ).fetchone()
            if row is not None:
                return Entry.from_row(row)
        return None

    async def lookup_representation(
        self, path: str, lang_key: str
    ) -> Entry | None:
        return await self._run(self._lookup_any_representation, path, lang_key)

    # ------------------------------------------------------------- mutations
    def _publish_200(
        self,
        *,
        path: str,
        lang_key: str,
        etag: str | None,
        content_type: str | None,
        cache_control: str | None,
        vary: str | None,
        blob_id: str,
        size: int,
        expires_at: float,
        purge_gen: int,
    ) -> int:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                INSERT INTO responses(
                    path, lang_key, status, etag, content_type,
                    cache_control, vary, blob_id, size, stored_at,
                    expires_at, active, purge_gen)
                VALUES (?, ?, 200, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (
                    path,
                    lang_key,
                    etag,
                    content_type,
                    cache_control,
                    vary,
                    blob_id,
                    size,
                    time.time(),
                    expires_at,
                    purge_gen,
                ),
            )
            new_id = cur.lastrowid
            # Only supersede earlier representations in the SAME cache
            # partition. Different language keys (and the language-
            # independent '*' key) are distinct objects and must stay
            # active so language isolation is preserved.
            self._conn.execute(
                """
                UPDATE responses SET active = 0
                 WHERE path = ? AND lang_key = ? AND id != ?
                """,
                (path, lang_key, new_id),
            )
            # A new language-independent ('*') representation replaces
            # every per-language representation of this path.
            if lang_key == "*":
                self._conn.execute(
                    """
                    UPDATE responses SET active = 0
                     WHERE path = ? AND lang_key != '*' AND id != ?
                    """,
                    (path, new_id),
                )
            self._conn.execute("COMMIT")
            return new_id
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    async def publish_200(self, **kwargs) -> int:
        return await self._run(self._publish_200, **kwargs)

    def _store_404(
        self,
        *,
        path: str,
        lang_key: str,
        etag: str | None,
        content_type: str | None,
        cache_control: str | None,
        vary: str | None,
        expires_at: float,
        purge_gen: int,
    ) -> int:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                INSERT INTO responses(
                    path, lang_key, status, etag, content_type,
                    cache_control, vary, blob_id, size, stored_at,
                    expires_at, active, purge_gen)
                VALUES (?, ?, 404, ?, ?, ?, ?, NULL, 0, ?, ?, 1, ?)
                """,
                (
                    path,
                    lang_key,
                    etag,
                    content_type,
                    cache_control,
                    vary,
                    time.time(),
                    expires_at,
                    purge_gen,
                ),
            )
            new_id = cur.lastrowid
            # An origin 404 means this partition's old body must never be
            # served to new requests. Scope it to the same language key
            # (or everything for a language-independent 404) so other
            # language partitions are not torn down.
            if lang_key == "*":
                self._conn.execute(
                    "UPDATE responses SET active = 0 "
                    "WHERE path = ? AND id != ?",
                    (path, new_id),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE responses SET active = 0
                     WHERE path = ? AND lang_key = ? AND id != ?
                    """,
                    (path, lang_key, new_id),
                )
            self._conn.execute("COMMIT")
            return new_id
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    async def store_404(self, **kwargs) -> int:
        return await self._run(self._store_404, **kwargs)

    def _touch_304(
        self,
        entry_id: int,
        *,
        etag: str | None,
        content_type: str | None,
        cache_control: str | None,
        vary: str | None,
        expires_at: float,
    ) -> None:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                UPDATE responses
                   SET etag = ?, content_type = ?, cache_control = ?,
                       vary = ?, expires_at = ?, stored_at = ?
                 WHERE id = ?
                """,
                (
                    etag,
                    content_type,
                    cache_control,
                    vary,
                    expires_at,
                    time.time(),
                    entry_id,
                ),
            )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    async def touch_304(self, entry_id: int, **kwargs) -> None:
        await self._run(self._touch_304, entry_id, **kwargs)

    def _get(self, entry_id: int) -> Entry | None:
        row = self._conn.execute(
            "SELECT * FROM responses WHERE id = ?", (entry_id,)
        ).fetchone()
        return Entry.from_row(row) if row else None

    async def get(self, entry_id: int) -> Entry | None:
        return await self._run(self._get, entry_id)

    def _deactivate_path(self, path: str) -> int:
        """Admin purge: bump the path generation and hide every entry."""
        now = time.time()
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(purge_gen), 0) AS g FROM purges "
                "WHERE path = ?",
                (path,),
            ).fetchone()
            gen = (row["g"] if row else 0) + 1
            self._conn.execute(
                """
                INSERT INTO purges(path, purge_gen, purged_at)
                VALUES (?, ?, ?)
                ON CONFLICT(path) DO UPDATE SET
                    purge_gen = excluded.purge_gen,
                    purged_at = excluded.purged_at
                """,
                (path, gen, now),
            )
            self._conn.execute(
                "UPDATE responses SET active = 0 WHERE path = ?", (path,)
            )
            self._conn.execute("COMMIT")
            return gen
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    async def deactivate_path(self, path: str) -> int:
        return await self._run(self._deactivate_path, path)

    def _get_purge_gen(self, path: str) -> int:
        row = self._conn.execute(
            "SELECT purge_gen FROM purges WHERE path = ?", (path,)
        ).fetchone()
        return row["purge_gen"] if row else 0

    async def get_purge_gen(self, path: str) -> int:
        return await self._run(self._get_purge_gen, path)

    def _list_blobs(self, active_only: bool) -> list[tuple[str, int, int]]:
        sql = (
            "SELECT blob_id, COUNT(*) AS n, "
            "SUM(CASE WHEN active = 1 THEN 1 ELSE 0 END) AS n_active "
            "FROM responses WHERE blob_id IS NOT NULL GROUP BY blob_id"
        )
        rows = self._conn.execute(sql).fetchall()
        out = []
        for r in rows:
            if active_only and r["n_active"] == 0:
                continue
            out.append((r["blob_id"], r["n"], r["n_active"]))
        return out

    async def list_blob_rows(
        self, active_only: bool = False
    ) -> list[tuple[str, int, int]]:
        return await self._run(self._list_blobs, active_only)

    async def blob_ids_referenced(self) -> set[str]:
        # Only ACTIVE rows keep a blob alive. A blob referenced solely by
        # superseded/purged (active=0) rows is garbage and may be deleted,
        # subject to reader refs and in-flight checks on the filesystem side.
        return {
            blob_id
            for blob_id, _n, n_active in await self.list_blob_rows()
            if n_active > 0
        }
