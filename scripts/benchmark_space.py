#!/usr/bin/env python3
"""Space benchmark: legacy v1 vs current v2 detail storage.

Writes the same 10,000 consecutive cycles into two empty databases — one in
the frozen pre-v2 schema (three rows per cycle, two indexes), one through the
current ``Store`` write path (one row per cycle, rowid primary key) — and
compares the bytes occupied by the detail table(s) and their indexes using
SQLite's dbstat vtab.

    python3 scripts/benchmark_space.py [--cycles 10000] [--keep-dir DIR]

Exits 0 when the new format saves at least 30 %, 1 otherwise.  Stdlib only.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.engine import apply_batch  # noqa: E402
from app.store import Store, detail_space_bytes  # noqa: E402

# Frozen v1 schema: what databases written by the previous version look like.
V1_SCHEMA = """
CREATE TABLE readings (
    cycle   INTEGER NOT NULL,
    phase   TEXT    NOT NULL CHECK (phase IN ('a','b','c')),
    value   REAL    NOT NULL,
    PRIMARY KEY (cycle, phase)
);
CREATE INDEX idx_readings_cycle ON readings(cycle);
"""


def build_v1(path: Path, cycles: range) -> None:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(V1_SCHEMA)
        conn.executemany(
            "INSERT INTO readings(cycle, phase, value) VALUES (?,?,?)",
            [(c, p, _val(c)) for c in cycles for p in "abc"],
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()


def build_v2(path: Path, cycles: range) -> None:
    store = Store(path)
    apply_batch(
        store,
        [{"cycle": c, "a": _val(c), "b": _val(c), "c": _val(c)} for c in cycles],
    )


def _val(c: int) -> float:
    # Non-integral values: both formats pay full 8-byte REALs per phase,
    # the conservative case for the new format.
    return 80.5 + (c % 37) * 0.25


def measured(path: Path) -> dict[str, int]:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        return detail_space_bytes(conn)
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycles", type=int, default=10_000)
    parser.add_argument(
        "--keep-dir",
        type=Path,
        default=None,
        help="keep the two databases in this directory instead of a temp dir",
    )
    args = parser.parse_args()
    cycles = range(1, args.cycles + 1)

    if args.keep_dir:
        args.keep_dir.mkdir(parents=True, exist_ok=True)
        workdir = Path(args.keep_dir)
        for name in ("v1.sqlite3", "v2.sqlite3"):
            for suffix in ("", "-wal", "-shm"):
                candidate = workdir / f"{name}{suffix}"
                if candidate.exists():
                    candidate.unlink()
        cleanup = None
    else:
        cleanup = tempfile.TemporaryDirectory(prefix="sag-bench-")
        workdir = Path(cleanup.name)

    try:
        v1_path, v2_path = workdir / "v1.sqlite3", workdir / "v2.sqlite3"
        build_v1(v1_path, cycles)
        build_v2(v2_path, cycles)
        old_objects = measured(v1_path)
        new_objects = measured(v2_path)
    finally:
        if cleanup is not None:
            cleanup.cleanup()

    old_total, new_total = sum(old_objects.values()), sum(new_objects.values())
    saving = 1 - new_total / old_total
    report = {
        "cycles": args.cycles,
        "old_detail_bytes": old_total,
        "new_detail_bytes": new_total,
        "saving_percent": round(saving * 100, 1),
        "required_percent": 30.0,
        "ok": saving >= 0.30,
        "old_objects": old_objects,
        "new_objects": new_objects,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
