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

Storage formats
---------------
Two detail formats coexist so that databases written by the previous version
keep working without a migration pass:

* ``readings`` (legacy v1): one row per (cycle, phase) — three rows per cycle,
  plus the ``(cycle, phase)`` primary-key index and ``idx_readings_cycle``.
  Databases created by the old version carry their history in this table.
* ``readings_v2`` (current): one row per cycle with all three phase values as
  REAL columns (the same 8-byte IEEE-754 doubles as v1, so no precision is
  lost).  ``cycle`` is the rowid primary key, so the table *is* its own index
  and needs no secondary index — per cycle this stores one row instead of
  three and drops two indexes entirely.

Migration is lazy and per cycle: every write stores the cycle in
``readings_v2`` and deletes any legacy rows for that cycle in the same
transaction, so after a commit each written cycle has exactly one detail
copy.  Cycles never rewritten stay in v1 forever; readers merge both tables
(a v1 cycle counts only when all three phase rows are present, exactly the
old "incomplete = missing" rule).  Old databases open directly: the schema
script only adds the empty ``readings_v2`` table.
"""
from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterable, Optional, TypeVar

SCHEMA = """
-- Legacy v1 detail: kept so pre-v2 databases open unchanged and keep serving
-- their history.  New writes never add rows here; a write to a cycle that
-- still has v1 rows converts it (v2 row written, v1 rows deleted) in the
-- same transaction.
CREATE TABLE IF NOT EXISTS readings (
    cycle   INTEGER NOT NULL,
    phase   TEXT    NOT NULL CHECK (phase IN ('a','b','c')),
    value   REAL    NOT NULL,
    PRIMARY KEY (cycle, phase)
);
CREATE INDEX IF NOT EXISTS idx_readings_cycle ON readings(cycle);

-- Current detail: one row per cycle, three REAL columns, rowid primary key.
CREATE TABLE IF NOT EXISTS readings_v2 (
    cycle   INTEGER PRIMARY KEY,
    va      REAL    NOT NULL,
    vb      REAL    NOT NULL,
    vc      REAL    NOT NULL
);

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

#: Base names of every table/index that stores per-cycle detail, in both
#: formats (the v1 primary-key autoindex is discovered by name prefix).
DETAIL_OBJECTS = ("readings", "readings_v2", "idx_readings_cycle")

VARIABLE_CHUNK = 500  # stay well under SQLITE_MAX_VARIABLE_NUMBER


def detail_object_names(conn: sqlite3.Connection) -> list[str]:
    """Names of every table/index storing per-cycle detail (both formats)."""
    names = []
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')"
    ).fetchall()
    for row in rows:
        name = row[0]  # works for both plain tuples and sqlite3.Row
        if name in DETAIL_OBJECTS or name.startswith("sqlite_autoindex_readings"):
            names.append(name)
    return sorted(names)


def detail_space_bytes(conn: sqlite3.Connection) -> dict[str, int]:
    """Bytes occupied by each detail table/index, via the SQLite dbstat vtab.

    Works on a live WAL database (dbstat reads the current b-tree through
    the pager); checkpoint first if a stable on-disk figure is wanted.
    """
    return {
        name: conn.execute(
            "SELECT COALESCE(SUM(pgsize), 0) FROM dbstat WHERE name=?", (name,)
        ).fetchone()[0]
        for name in detail_object_names(conn)
    }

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
        """Store one cycle in the current format.

        The v2 row carries the full-precision values; any legacy v1 rows for
        the same cycle are deleted in the same statement batch, so after the
        surrounding transaction commits the cycle has exactly one detail copy.
        """
        conn.execute(
            "INSERT INTO readings_v2(cycle, va, vb, vc) VALUES(?,?,?,?) "
            "ON CONFLICT(cycle) DO UPDATE SET "
            "va=excluded.va, vb=excluded.vb, vc=excluded.vc",
            (cycle, values["a"], values["b"], values["c"]),
        )
        conn.execute("DELETE FROM readings WHERE cycle=?", (cycle,))

    @staticmethod
    def data_bounds(conn: sqlite3.Connection) -> tuple[Optional[int], Optional[int]]:
        """Smallest/largest cycle number present in either detail format."""
        lo = hi = None
        for table in ("readings", "readings_v2"):
            row = conn.execute(
                f"SELECT MIN(cycle) AS lo, MAX(cycle) AS hi FROM {table}"
            ).fetchone()
            if row["lo"] is not None:
                lo = row["lo"] if lo is None else min(lo, row["lo"])
                hi = row["hi"] if hi is None else max(hi, row["hi"])
        return lo, hi

    @staticmethod
    def _merge_legacy(
        rows: Iterable[sqlite3.Row],
        into: dict[int, dict[str, float]],
    ) -> None:
        """Add complete v1 readings to ``into`` (v2 cycles already there win).

        A v1 cycle counts only when all three phase rows are present — the
        long-standing "incomplete = missing cycle" rule, unchanged for the
        mixed-format store.
        """
        grouped: dict[int, dict[str, float]] = {}
        for row in rows:
            grouped.setdefault(row["cycle"], {})[row["phase"]] = row["value"]
        for cycle, values in grouped.items():
            if len(values) == 3 and cycle not in into:
                into[cycle] = values

    @staticmethod
    def readings_in_range(conn: sqlite3.Connection, lo: int, hi: int) -> dict[int, dict[str, float]]:
        """All complete readings in [lo, hi], merged across both formats.

        Incomplete legacy cycles (fewer than three phase rows) are omitted,
        exactly as before; a cycle present in both tables resolves to v2.
        """
        merged: dict[int, dict[str, float]] = {}
        rows = conn.execute(
            "SELECT cycle, va, vb, vc FROM readings_v2 "
            "WHERE cycle BETWEEN ? AND ?",
            (lo, hi),
        ).fetchall()
        for row in rows:
            merged[row["cycle"]] = {"a": row["va"], "b": row["vb"], "c": row["vc"]}
        legacy = conn.execute(
            "SELECT cycle, phase, value FROM readings "
            "WHERE cycle BETWEEN ? AND ?",
            (lo, hi),
        ).fetchall()
        Store._merge_legacy(legacy, merged)
        return merged

    @staticmethod
    def readings_for_cycles(
        conn: sqlite3.Connection, cycles: Iterable[int]
    ) -> dict[int, dict[str, float]]:
        """Complete readings for the listed cycles, merged across formats."""
        wanted = list(cycles)
        merged: dict[int, dict[str, float]] = {}
        for start in range(0, len(wanted), VARIABLE_CHUNK):
            chunk = wanted[start:start + VARIABLE_CHUNK]
            placeholders = ",".join("?" * len(chunk))
            rows = conn.execute(
                f"SELECT cycle, va, vb, vc FROM readings_v2 "
                f"WHERE cycle IN ({placeholders})",
                chunk,
            ).fetchall()
            for row in rows:
                merged[row["cycle"]] = {
                    "a": row["va"], "b": row["vb"], "c": row["vc"],
                }
        for start in range(0, len(wanted), VARIABLE_CHUNK):
            chunk = wanted[start:start + VARIABLE_CHUNK]
            placeholders = ",".join("?" * len(chunk))
            legacy = conn.execute(
                f"SELECT cycle, phase, value FROM readings "
                f"WHERE cycle IN ({placeholders})",
                chunk,
            ).fetchall()
            Store._merge_legacy(legacy, merged)
        return merged

    @staticmethod
    def reading_stats(conn: sqlite3.Connection) -> tuple[int, Optional[int], Optional[int]]:
        """(distinct cycle count, min cycle, max cycle) across both formats."""
        row = conn.execute(
            "SELECT COUNT(*) AS n, MIN(cycle) AS lo, MAX(cycle) AS hi FROM ("
            "  SELECT cycle FROM readings_v2"
            "  UNION"
            "  SELECT cycle FROM readings"
            ")"
        ).fetchone()
        return row["n"], row["lo"], row["hi"]
