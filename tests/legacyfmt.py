"""Build genuine v1 (pre-migration) database files for the storage tests.

The schema below is a frozen snapshot of what the previous version created;
databases built here contain *only* the legacy ``readings`` table (three rows
per cycle) plus events/meta — no ``readings_v2`` — exactly what an old
deployment hands to the new code.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Iterable

# Frozen v1 schema (do not "improve": this is what old databases look like).
V1_SCHEMA = """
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


def expand(readings: dict[int, dict[str, float]]) -> list[tuple[int, str, float]]:
    """{cycle: {"a": v, ...}} -> flat (cycle, phase, value) rows."""
    return [
        (cycle, phase, value)
        for cycle, phases in readings.items()
        for phase, value in phases.items()
    ]


def create_legacy_db(path: Path, rows: Iterable[tuple[int, str, float]]) -> Path:
    """Create a v1-format database file exactly as the old writer left it."""
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(V1_SCHEMA)
        conn.executemany(
            "INSERT INTO readings(cycle, phase, value) VALUES (?,?,?)", rows
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return path


def table_names(path: Path) -> set[str]:
    conn = sqlite3.connect(str(path))
    try:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
    finally:
        conn.close()


def legacy_row_count(path: Path, cycle: int) -> int:
    """How many v1 detail rows exist for one cycle (0..3)."""
    conn = sqlite3.connect(str(path))
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM readings WHERE cycle=?", (cycle,)
        ).fetchone()[0]
    finally:
        conn.close()


def v2_row_count(path: Path, cycle: int) -> int:
    conn = sqlite3.connect(str(path))
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM readings_v2 WHERE cycle=?", (cycle,)
        ).fetchone()[0]
    finally:
        conn.close()
