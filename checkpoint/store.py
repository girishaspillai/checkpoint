"""SQLite storage: the durable log that makes crash recovery possible.

Three tables:
  workflows  one row per run: status, arguments, result, and which worker holds it (the lease)
  steps      one row per *completed* step: its position, name and JSON output (the replay log)
  events     an append-only history of everything that happened, used for timelines and debugging

Every write that changes a workflow's state checks that the caller still owns it ("fencing"),
so a worker whose lease expired can never overwrite the work of the worker that replaced it.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

from .errors import LeaseLost

PENDING, RUNNING, SUCCEEDED, FAILED, CANCELLED = "PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"
TERMINAL = (SUCCEEDED, FAILED, CANCELLED)

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflows (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    args        TEXT NOT NULL,
    status      TEXT NOT NULL,
    result      TEXT,
    error       TEXT,
    owner       TEXT,
    lease_until REAL,
    run_after   REAL NOT NULL,
    runs        INTEGER NOT NULL DEFAULT 0,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS workflows_runnable ON workflows (status, run_after);

CREATE TABLE IF NOT EXISTS steps (
    workflow_id TEXT NOT NULL REFERENCES workflows (id),
    seq         INTEGER NOT NULL,
    name        TEXT NOT NULL,
    output      TEXT NOT NULL,
    attempts    INTEGER NOT NULL,
    started_at  REAL NOT NULL,
    finished_at REAL NOT NULL,
    PRIMARY KEY (workflow_id, seq)
);

CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id TEXT NOT NULL,
    at          REAL NOT NULL,
    kind        TEXT NOT NULL,
    seq         INTEGER,
    detail      TEXT
);
CREATE INDEX IF NOT EXISTS events_by_workflow ON events (workflow_id, id);
"""


class Store:
    def __init__(self, path: str) -> None:
        if path == ":memory:":
            raise ValueError("Checkpoint needs a file path: each thread opens its own connection to it")
        self.path = path
        self._local = threading.local()
        self._conn().executescript(SCHEMA)

    # connections and transactions

    def _conn(self) -> sqlite3.Connection:
        """One connection per thread; SQLite connections must not be shared across threads."""
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")  # readers don't block the writer
            conn.execute("PRAGMA synchronous=FULL")  # a committed step survives power loss, not just a crash
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """BEGIN IMMEDIATE takes the write lock up front, so check-then-update is atomic across processes."""
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")

    @staticmethod
    def _event(conn: sqlite3.Connection, workflow_id: str, kind: str, seq: int | None = None, detail: str = "") -> None:
        conn.execute(
            "INSERT INTO events (workflow_id, at, kind, seq, detail) VALUES (?, ?, ?, ?, ?)",
            (workflow_id, time.time(), kind, seq, detail),
        )

    @staticmethod
    def _assert_owner(conn: sqlite3.Connection, workflow_id: str, owner: str) -> None:
        row = conn.execute("SELECT owner, status FROM workflows WHERE id = ?", (workflow_id,)).fetchone()
        if row is None or row["owner"] != owner or row["status"] != RUNNING:
            raise LeaseLost(f"worker {owner} no longer owns workflow {workflow_id}")

    # creating and claiming work

    def create(self, workflow_id: str, name: str, args: dict) -> tuple[sqlite3.Row, bool]:
        """Insert a new PENDING workflow. Starting the same id twice is a no-op (idempotent start)."""
        now = time.time()
        with self._tx() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO workflows (id, name, args, status, run_after, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (workflow_id, name, json.dumps(args), PENDING, now, now, now),
            )
            created = cur.rowcount == 1
            if created:
                self._event(conn, workflow_id, "created", detail=name)
            row = conn.execute("SELECT * FROM workflows WHERE id = ?", (workflow_id,)).fetchone()
        return row, created

    def claim(self, owner: str, lease_seconds: float, workflow_id: str | None = None) -> sqlite3.Row | None:
        """Atomically take one runnable workflow: a PENDING one whose timer is due, or a RUNNING one
        whose worker stopped renewing its lease (it crashed or hung). Returns None if nothing is runnable."""
        now = time.time()
        only_this = "AND id = ?" if workflow_id else ""
        params: tuple = (now, now, workflow_id) if workflow_id else (now, now)
        with self._tx() as conn:
            row = conn.execute(
                f"""SELECT * FROM workflows
                    WHERE ((status = '{PENDING}' AND run_after <= ?) OR (status = '{RUNNING}' AND lease_until < ?))
                    {only_this}
                    ORDER BY run_after LIMIT 1""",
                params,
            ).fetchone()
            if row is None:
                return None
            conn.execute(
                "UPDATE workflows SET status = ?, owner = ?, lease_until = ?, runs = runs + 1, updated_at = ?"
                " WHERE id = ?",
                (RUNNING, owner, now + lease_seconds, now, row["id"]),
            )
            if row["status"] == RUNNING:
                self._event(conn, row["id"], "recovered", detail=f"lease of {row['owner']} expired; taken by {owner}")
            return conn.execute("SELECT * FROM workflows WHERE id = ?", (row["id"],)).fetchone()

    def heartbeat(self, workflow_id: str, owner: str, lease_seconds: float) -> bool:
        """Extend the lease. Returns False if this worker has lost the workflow."""
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE workflows SET lease_until = ? WHERE id = ? AND owner = ? AND status = ?",
                (time.time() + lease_seconds, workflow_id, owner, RUNNING),
            )
            return cur.rowcount == 1

    # recording progress (all fenced by ownership)

    def completed_steps(self, workflow_id: str) -> dict[int, sqlite3.Row]:
        rows = self._conn().execute("SELECT * FROM steps WHERE workflow_id = ? ORDER BY seq", (workflow_id,))
        return {r["seq"]: r for r in rows}

    def record_step(
        self, workflow_id: str, owner: str, seq: int, name: str, output: str, attempts: int, started_at: float
    ) -> None:
        with self._tx() as conn:
            self._assert_owner(conn, workflow_id, owner)
            conn.execute(
                "INSERT INTO steps VALUES (?, ?, ?, ?, ?, ?, ?)",
                (workflow_id, seq, name, output, attempts, started_at, time.time()),
            )
            self._event(conn, workflow_id, "step_succeeded", seq, name)

    def finish(self, workflow_id: str, owner: str, status: str, result: str | None = None, error: str = "") -> None:
        with self._tx() as conn:
            self._assert_owner(conn, workflow_id, owner)
            conn.execute(
                "UPDATE workflows SET status = ?, result = ?, error = ?, owner = NULL, lease_until = NULL,"
                " updated_at = ? WHERE id = ?",
                (status, result, error or None, time.time(), workflow_id),
            )
            self._event(conn, workflow_id, status.lower(), detail=error)

    def suspend(self, workflow_id: str, owner: str, wake_at: float) -> None:
        """Release the workflow until `wake_at`. No thread is held while it waits."""
        with self._tx() as conn:
            self._assert_owner(conn, workflow_id, owner)
            conn.execute(
                "UPDATE workflows SET status = ?, run_after = ?, owner = NULL, lease_until = NULL, updated_at = ?"
                " WHERE id = ?",
                (PENDING, wake_at, time.time(), workflow_id),
            )

    def event(self, workflow_id: str, kind: str, seq: int | None = None, detail: str = "") -> None:
        with self._tx() as conn:
            self._event(conn, workflow_id, kind, seq, detail)

    # operator actions

    def retry(self, workflow_id: str) -> bool:
        """Re-queue a FAILED or CANCELLED workflow. Completed steps are kept, so it resumes, not restarts."""
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE workflows SET status = ?, error = NULL, run_after = ?, updated_at = ?"
                " WHERE id = ? AND status IN (?, ?)",
                (PENDING, time.time(), time.time(), workflow_id, FAILED, CANCELLED),
            )
            if cur.rowcount:
                self._event(conn, workflow_id, "retried")
            return cur.rowcount == 1

    def cancel(self, workflow_id: str) -> bool:
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE workflows SET status = ?, owner = NULL, lease_until = NULL, updated_at = ?"
                " WHERE id = ? AND status IN (?, ?)",
                (CANCELLED, time.time(), workflow_id, PENDING, RUNNING),
            )
            if cur.rowcount:
                self._event(conn, workflow_id, "cancelled")
            return cur.rowcount == 1

    # reads

    def get(self, workflow_id: str) -> sqlite3.Row | None:
        return self._conn().execute("SELECT * FROM workflows WHERE id = ?", (workflow_id,)).fetchone()

    def list(self, status: str | None = None, limit: int = 50) -> list[sqlite3.Row]:
        if status:
            sql, params = "SELECT * FROM workflows WHERE status = ? ORDER BY created_at DESC LIMIT ?", (status, limit)
        else:
            sql, params = "SELECT * FROM workflows ORDER BY created_at DESC LIMIT ?", (limit,)
        return self._conn().execute(sql, params).fetchall()

    def events(self, workflow_id: str) -> list[sqlite3.Row]:
        return self._conn().execute("SELECT * FROM events WHERE workflow_id = ? ORDER BY id", (workflow_id,)).fetchall()

    def unfinished_count(self) -> int:
        row = (
            self._conn()
            .execute("SELECT COUNT(*) AS n FROM workflows WHERE status IN (?, ?)", (PENDING, RUNNING))
            .fetchone()
        )
        return row["n"]
