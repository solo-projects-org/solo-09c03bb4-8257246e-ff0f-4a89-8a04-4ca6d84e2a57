"""SQLite storage with snapshot isolation for readers/writers.

Design notes
------------
* Readings and events live in the same SQLite file.
* Every mutation is a single ``BEGIN IMMEDIATE`` transaction: readings are
  written and the affected event rows are recomputed before COMMIT, so a
  reader never observes a half-applied correction.
* Writers additionally serialise on a Python lock so a recompute never observes
  a stale base after another transaction committed in the same process.
  Cross-process writes are serialised by SQLite's own write lock.
* Readers open an explicit ``BEGIN`` transaction and take the commit counter
  inside it, so every response reflects exactly one committed snapshot.
"""
from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Optional, TypeVar

SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    cycle   INTEGER NOT NULL,
    phase   TEXT    NOT NULL CHECK (phase IN ('a','b','c')),
    value   REAL    NOT NULL,
    PRIMARY KEY (cycle, phase)
);
CREATE INDEX IF NOT EXISTS idx_readings_cycle ON readings(cycle);

CREATE TABLE IF NOT EXISTS events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    first_cycle   INTEGER NOT NULL,
    last_cycle    INTEGER NOT NULL,
    min_a         REAL    NOT NULL,
    min_b         REAL    NOT NULL,
    min_c         REAL    NOT NULL,
    recovery_seen INTEGER NOT NULL,
    CHECK (first_cycle <= last_cycle),
    CHECK (recovery_seen IN (0, 1))
);
CREATE INDEX IF NOT EXISTS idx_events_range ON events(first_cycle, last_cycle);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('commit_seq', '0');
"""

T = TypeVar("T")


class Store:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._write_lock = threading.RLock()
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        # One connection per operation keeps reader connections independent so
        # SQLite's locking gives each query a single committed snapshot.
        # WAL is persistent in the database file, so it is set once in __init__.
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @contextmanager
    def _reader(self):
        conn = self._connect()
        try:
            # BEGIN starts a read transaction; all statements on this
            # connection then see exactly one committed snapshot.
            conn.execute("BEGIN")
            yield conn
        finally:
            if conn.in_transaction:
                conn.execute("COMMIT")
            conn.close()

    def read(self, fn: Callable[[sqlite3.Connection], T]) -> tuple[T, int]:
        """Run ``fn`` against a single committed snapshot.

        The commit sequence number is read inside the same transaction, so the
        returned value and ``commit_id`` always describe the same state.
        """
        with self._reader() as conn:
            try:
                commit_id = self._commit_seq(conn)
                return fn(conn), commit_id
            except Exception:
                # Close the read transaction (and any read locks) on error.
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

    def mutate(self, fn: Callable[[sqlite3.Connection], T]) -> tuple[T, int]:
        """Run ``fn`` inside one serialised, all-or-nothing transaction.

        Raises any exception from ``fn`` after rolling back, leaving readings
        and events exactly as they were.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                commit_id = self._commit_seq(conn) + 1
                conn.execute(
                    "UPDATE meta SET value=? WHERE key='commit_seq'",
                    (str(commit_id),),
                )
                conn.execute("COMMIT")
                return result, commit_id
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # -- helpers ---------------------------------------------------------
    @staticmethod
    def _commit_seq(conn: sqlite3.Connection) -> int:
        row = conn.execute("SELECT value FROM meta WHERE key='commit_seq'").fetchone()
        return int(row["value"])

    @staticmethod
    def upsert_reading(conn: sqlite3.Connection, cycle: int, values: dict[str, float]) -> None:
        for phase in ("a", "b", "c"):
            conn.execute(
                "INSERT INTO readings(cycle, phase, value) VALUES(?,?,?) "
                "ON CONFLICT(cycle, phase) DO UPDATE SET value=excluded.value",
                (cycle, phase, values[phase]),
            )

    @staticmethod
    def data_bounds(conn: sqlite3.Connection) -> tuple[Optional[int], Optional[int]]:
        row = conn.execute("SELECT MIN(cycle) AS lo, MAX(cycle) AS hi FROM readings").fetchone()
        return row["lo"], row["hi"]

    @staticmethod
    def readings_in_range(conn: sqlite3.Connection, lo: int, hi: int) -> dict[int, dict[str, float]]:
        """All complete readings in [lo, hi]. Incomplete cycles are omitted."""
        rows = conn.execute(
            "SELECT cycle, phase, value FROM readings "
            "WHERE cycle BETWEEN ? AND ? ORDER BY cycle",
            (lo, hi),
        ).fetchall()
        grouped: dict[int, dict[str, float]] = {}
        for row in rows:
            grouped.setdefault(row["cycle"], {})[row["phase"]] = row["value"]
        return {c: v for c, v in grouped.items() if len(v) == 3}
