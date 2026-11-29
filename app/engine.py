"""Sag-event detection and incremental recomputation.

Semantics (fixed by the operating requirement)
----------------------------------------------
* START: an event begins at the first cycle where **any** phase is strictly
  below 90% of nominal.
* END: an in-progress event ends only at the first cycle where **all three**
  phases are at least 92%; that recovery cycle itself is *not* part of the
  event ("回升周波不计入").
* Cycles in the hysteresis band (>=90% but <92% for at least one phase) keep
  an event running and are counted in it and in the per-phase minima.
* A gap in cycle numbers or the end of the stored readings closes any event in
  progress with ``recovery_seen=False``; detection restarts after the gap.
* Events contain ``first_cycle`` (first counted cycle), ``last_cycle`` (last
  counted cycle), per-phase minima over counted cycles, and the recovery flag.

Incremental recomputation
-------------------------
Only the changed cycle range is edited, but event boundaries can merge or
split across it.  Scanning outwards from the changed range we stop at the
nearest *unchanged* cycle whose three phases are all >=92% (such a cycle can
never be inside a sag and therefore bounds the affected neighbourhood), at a
missing cycle number (events cannot cross a gap), or at the edge of the data.
Everything between the two boundaries is read and re-detected, and events
intersecting that window are replaced in the same transaction.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from typing import Iterable, Optional

from .store import Store

START_THRESHOLD = 90.0
END_THRESHOLD = 92.0
PHASES = ("a", "b", "c")


@dataclass
class DetectionEvent:
    first_cycle: int
    last_cycle: int
    min_a: float
    min_b: float
    min_c: float
    recovery_seen: bool

    def as_dict(self) -> dict:
        return {
            "first_cycle": self.first_cycle,
            "last_cycle": self.last_cycle,
            "phases": {"a": self.min_a, "b": self.min_b, "c": self.min_c},
            "recovery_seen": self.recovery_seen,
        }


@dataclass
class _Active:
    first: int
    last: int
    minima: dict[str, float]


@dataclass
class RecomputeWindow:
    first_cycle: int
    last_cycle: int
    left_anchor: Optional[int]
    right_anchor: Optional[int]
    left_boundary: str  # "anchor" | "gap" | "data_start"
    right_boundary: str  # "anchor" | "gap" | "data_end"
    cycles_read: int = 0
    events_replaced: int = 0


@dataclass
class BatchSummary:
    accepted: int
    inserted: list[int] = field(default_factory=list)
    corrected: list[int] = field(default_factory=list)
    unchanged: list[int] = field(default_factory=list)
    window: Optional[RecomputeWindow] = None
    windows: list[RecomputeWindow] = field(default_factory=list)
    cycles_read: int = 0
    events_replaced: int = 0
    events: list[dict] = field(default_factory=list)


def starts_sag(values: dict[str, float]) -> bool:
    return any(values[p] < START_THRESHOLD for p in PHASES)


def all_recovered(values: dict[str, float]) -> bool:
    return all(values[p] >= END_THRESHOLD for p in PHASES)


def detect_events(readings: dict[int, dict[str, float]]) -> list[DetectionEvent]:
    """Detect events in a set of complete readings.

    ``readings`` may contain gaps; every gap acts as an event boundary.
    """
    events: list[DetectionEvent] = []
    active: Optional[_Active] = None
    previous: Optional[int] = None

    def close(recovered: bool) -> None:
        nonlocal active
        assert active is not None
        events.append(
            DetectionEvent(
                first_cycle=active.first,
                last_cycle=active.last,
                min_a=active.minima["a"],
                min_b=active.minima["b"],
                min_c=active.minima["c"],
                recovery_seen=recovered,
            )
        )
        active = None

    for cycle in sorted(readings):
        values = readings[cycle]
        if previous is not None and cycle != previous + 1:
            # Missing cycle numbers terminate an in-progress event and force
            # fresh judgement for the first cycle after the gap.
            if active is not None:
                close(recovered=False)
        if active is None:
            if starts_sag(values):
                active = _Active(first=cycle, last=cycle, minima=dict(values))
        elif all_recovered(values):
            # Recovery cycle itself is not counted.
            close(recovered=True)
        else:
            active.last = cycle
            for p in PHASES:
                if values[p] < active.minima[p]:
                    active.minima[p] = values[p]
        previous = cycle

    if active is not None:
        # End of available readings while still in an event.
        close(recovered=False)
    return events


def _changed_runs(changed: set[int]) -> list[tuple[int, int]]:
    """Split changed cycle numbers into maximal contiguous runs."""
    runs: list[tuple[int, int]] = []
    start = prev = None
    for cycle in sorted(changed):
        if prev is None or cycle != prev + 1:
            if start is not None:
                runs.append((start, prev))
            start = cycle
        prev = cycle
    if start is not None:
        runs.append((start, prev))
    return runs


def _merge_windows(windows: list[RecomputeWindow]) -> list[RecomputeWindow]:
    merged: list[RecomputeWindow] = []
    for window in sorted(windows, key=lambda w: w.first_cycle):
        if merged and window.first_cycle <= merged[-1].last_cycle:
            previous = merged[-1]
            merged[-1] = RecomputeWindow(
                first_cycle=previous.first_cycle,
                last_cycle=max(previous.last_cycle, window.last_cycle),
                left_anchor=previous.left_anchor,
                right_anchor=window.right_anchor,
                left_boundary=previous.left_boundary,
                right_boundary=window.right_boundary,
            )
        else:
            merged.append(window)
    return merged


SCAN_CHUNK = 512


def _load_chunk(
    conn: sqlite3.Connection, lo: int, hi: int
) -> dict[int, dict[str, float]]:
    rows = conn.execute(
        "SELECT cycle, phase, value FROM readings "
        "WHERE cycle BETWEEN ? AND ?",
        (lo, hi),
    ).fetchall()
    grouped: dict[int, dict[str, float]] = {}
    for row in rows:
        grouped.setdefault(row["cycle"], {})[row["phase"]] = row["value"]
    return {c: v for c, v in grouped.items() if len(v) == 3}


def _scan_left(
    conn: sqlite3.Connection, changed: set[int], start: int, data_lo: int
) -> tuple[str, int, Optional[int]]:
    """Walk down from ``start``: (boundary kind, window edge, anchor)."""
    c = start
    while c >= data_lo:
        lo = max(data_lo, c - SCAN_CHUNK + 1)
        chunk = _load_chunk(conn, lo, c)
        for cycle in range(c, lo - 1, -1):
            values = chunk.get(cycle)
            if values is None:
                return "gap", cycle + 1, None  # first detail cycle after gap
            if cycle not in changed and all_recovered(values):
                return "anchor", cycle, cycle  # clean marker; never in an event
        c = lo - 1
    return "data_start", data_lo, None


def _scan_right(
    conn: sqlite3.Connection, changed: set[int], start: int, data_hi: int
) -> tuple[str, int, Optional[int]]:
    c = start
    while c <= data_hi:
        hi = min(data_hi, c + SCAN_CHUNK - 1)
        chunk = _load_chunk(conn, c, hi)
        for cycle in range(c, hi + 1):
            values = chunk.get(cycle)
            if values is None:
                return "gap", cycle - 1, None
            if cycle not in changed and all_recovered(values):
                return "anchor", cycle, cycle
        c = hi + 1
    return "data_end", data_hi, None


def _boundary_scan(
    conn: sqlite3.Connection,
    changed: set[int],
    changed_lo: int,
    changed_hi: int,
    data_lo: int,
    data_hi: int,
) -> RecomputeWindow:
    """Locate the smallest safe window around one contiguous run of changes.

    Scanning outwards we stop at the nearest *unchanged* cycle whose three
    phases are all >=92% (such a cycle can never be inside a sag and therefore
    bounds the affected neighbourhood), at a missing cycle number (events
    cannot cross a gap), or at the edge of the data.  The boundary cycle itself
    is kept in the detail window as a visible recovery marker; being >=92% it
    is never counted in an event.
    """
    left_boundary, left_edge, left_anchor = _scan_left(
        conn, changed, changed_lo - 1, data_lo
    )
    right_boundary, right_edge, right_anchor = _scan_right(
        conn, changed, changed_hi + 1, data_hi
    )
    return RecomputeWindow(
        first_cycle=left_edge,
        last_cycle=right_edge,
        left_anchor=left_anchor,
        right_anchor=right_anchor,
        left_boundary=left_boundary,
        right_boundary=right_boundary,
    )


def _fetch_old_values(
    conn: sqlite3.Connection, cycles: Iterable[int]
) -> dict[int, dict[str, float]]:
    """Values currently stored for the listed cycles (complete readings only)."""
    wanted = list(cycles)
    result: dict[int, dict[str, float]] = {}
    for start in range(0, len(wanted), 500):
        chunk = wanted[start:start + 500]
        placeholders = ",".join("?" * len(chunk))
        rows = conn.execute(
            f"SELECT cycle, phase, value FROM readings WHERE cycle IN ({placeholders})",
            chunk,
        ).fetchall()
        grouped: dict[int, dict[str, float]] = {}
        for row in rows:
            grouped.setdefault(row["cycle"], {})[row["phase"]] = row["value"]
        for cycle, values in grouped.items():
            if len(values) == 3:
                result[cycle] = values
    return result


def _replace_events(
    conn: sqlite3.Connection,
    window: RecomputeWindow,
    readings: dict[int, dict[str, float]],
) -> list[DetectionEvent]:
    # Events that intersect the recompute window are exactly the ones whose
    # boundaries can have changed; delete them and re-detect from detail.
    cursor = conn.execute(
        "DELETE FROM events WHERE first_cycle <= ? AND last_cycle >= ?",
        (window.last_cycle, window.first_cycle),
    )
    removed = cursor.rowcount
    detected = detect_events(readings)
    for event in detected:
        conn.execute(
            "INSERT INTO events(first_cycle, last_cycle, min_a, min_b, min_c, recovery_seen) "
            "VALUES(?,?,?,?,?,?)",
            (
                event.first_cycle,
                event.last_cycle,
                event.min_a,
                event.min_b,
                event.min_c,
                1 if event.recovery_seen else 0,
            ),
        )
    return detected, removed


def _events_intersecting(
    conn: sqlite3.Connection, lo: int, hi: int
) -> list[DetectionEvent]:
    rows = conn.execute(
        "SELECT first_cycle, last_cycle, min_a, min_b, min_c, recovery_seen "
        "FROM events WHERE first_cycle <= ? AND last_cycle >= ? "
        "ORDER BY first_cycle, last_cycle",
        (hi, lo),
    ).fetchall()
    return [
        DetectionEvent(
            first_cycle=r["first_cycle"],
            last_cycle=r["last_cycle"],
            min_a=r["min_a"],
            min_b=r["min_b"],
            min_c=r["min_c"],
            recovery_seen=bool(r["recovery_seen"]),
        )
        for r in rows
    ]


def apply_batch(store: Store, batch_readings: list[dict]) -> tuple[BatchSummary, int]:
    """Insert/update readings and recompute affected events atomically.

    If anything raises, ``Store.mutate`` rolls the whole transaction back, so
    both the previous readings and the previous event rows survive unchanged.
    """

    def work(conn: sqlite3.Connection) -> BatchSummary:
        cycles = [r["cycle"] for r in batch_readings]
        old = _fetch_old_values(conn, cycles)

        summary = BatchSummary(accepted=len(batch_readings))
        changed: set[int] = set()
        for reading in batch_readings:
            cycle = reading["cycle"]
            new_values = {p: float(reading[p]) for p in PHASES}
            prior = old.get(cycle)
            if prior is None:
                summary.inserted.append(cycle)
                changed.add(cycle)
            elif any(prior[p] != new_values[p] for p in PHASES):
                summary.corrected.append(cycle)
                changed.add(cycle)
            else:
                summary.unchanged.append(cycle)
            Store.upsert_reading(conn, cycle, new_values)

        summary.inserted.sort()
        summary.corrected.sort()
        summary.unchanged.sort()
        if not changed:
            return summary

        data_lo, data_hi = Store.data_bounds(conn)
        windows = _merge_windows(
            [
                _boundary_scan(conn, changed, run_lo, run_hi, data_lo, data_hi)
                for run_lo, run_hi in _changed_runs(changed)
            ]
        )
        summary.cycles_read = 0
        summary.events_replaced = 0
        summary.events = []
        for window in windows:
            readings = Store.readings_in_range(
                conn, window.first_cycle, window.last_cycle
            )
            _detected, removed = _replace_events(conn, window, readings)
            window.cycles_read = len(readings)
            window.events_replaced = removed
            summary.cycles_read += len(readings)
            summary.events_replaced += removed
            summary.events.extend(
                e.as_dict()
                for e in _events_intersecting(
                    conn, window.first_cycle, window.last_cycle
                )
            )
        summary.window = windows[0] if len(windows) == 1 else None
        summary.windows = windows
        return summary

    return store.mutate(work)


def query_events(store: Store, start_cycle: int, end_cycle: int) -> tuple[list[dict], int]:
    if start_cycle > end_cycle:
        raise ValueError("start_cycle must not exceed end_cycle")

    def work(conn: sqlite3.Connection) -> list[dict]:
        return [e.as_dict() for e in _events_intersecting(conn, start_cycle, end_cycle)]

    return store.read(work)


def get_stats(store: Store, feeder: str) -> tuple[dict, int]:
    def work(conn: sqlite3.Connection) -> dict:
        row = conn.execute(
            "SELECT COUNT(DISTINCT cycle) AS n, MIN(cycle) AS lo, MAX(cycle) AS hi "
            "FROM readings"
        ).fetchone()
        events = conn.execute("SELECT COUNT(*) AS n FROM events").fetchone()["n"]
        return {
            "feeder": feeder,
            "reading_count": row["n"],
            "cycle_min": row["lo"],
            "cycle_max": row["hi"],
            "event_count": events,
        }

    return store.read(work)


def rebuild_all(store: Store) -> tuple[int, int]:
    """Full re-detection, mainly for administrative recovery/testing."""

    def work(conn: sqlite3.Connection) -> int:
        conn.execute("DELETE FROM events")
        lo, hi = Store.data_bounds(conn)
        if lo is None:
            return 0
        readings = Store.readings_in_range(conn, lo, hi)
        window = RecomputeWindow(lo, hi, None, None, "data_start", "data_end")
        detected, _ = _replace_events(conn, window, readings)
        return len(detected)

    return store.mutate(work)
