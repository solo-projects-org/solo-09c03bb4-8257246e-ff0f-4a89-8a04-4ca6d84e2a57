"""Property-style invariant check against a brute-force oracle.

Random batches are applied to the incremental engine; after every batch the
stored event table must equal a full re-detection of every stored reading.
"""
from __future__ import annotations

import random

import pytest

from app.engine import apply_batch, detect_events
from app.store import Store


def brute_force(store: Store):
    readings, _ = store.read(lambda conn: Store.readings_in_range(conn, 0, 10**9))
    return {e.as_dict()["first_cycle"]: e.as_dict() for e in detect_events(readings)}


def stored_events(store: Store):
    def work(conn):
        rows = conn.execute(
            "SELECT first_cycle, last_cycle, min_a, min_b, min_c, recovery_seen "
            "FROM events ORDER BY first_cycle"
        ).fetchall()
        return [
            {
                "first_cycle": r["first_cycle"],
                "last_cycle": r["last_cycle"],
                "phases": {"a": r["min_a"], "b": r["min_b"], "c": r["min_c"]},
                "recovery_seen": bool(r["recovery_seen"]),
            }
            for r in rows
        ]

    return store.read(work)[0]


def test_incremental_matches_full_detection(store_factory):
    store = store_factory
    rng = random.Random(20261128)
    levels = [60.0, 78.0, 85.0, 89.0, 90.0, 91.0, 92.0, 95.0, 100.0]

    def check(step):
        expected = sorted(brute_force(store).values(), key=lambda e: e["first_cycle"])
        assert stored_events(store) == expected, f"diverged at step {step}"

    for step in range(80):
        if step % 2 == 0:
            # Contiguous window: exercises event merge/split inside the range.
            start = rng.randint(1, 35)
            width = rng.randint(1, 8)
            cycles = list(range(start, start + width))
        else:
            # Sparse edits: exercises gap handling and boundaries at edits.
            cycles = rng.sample(range(1, 45), rng.randint(1, 6))
        payload = [
            {
                "cycle": c,
                "a": rng.choice(levels),
                "b": rng.choice(levels),
                "c": rng.choice(levels),
            }
            for c in cycles
        ]
        apply_batch(store, payload)
        check(step)


def test_gap_cycles_never_join_events(store_factory):
    store = store_factory
    apply_batch(
        store,
        [
            {"cycle": 1, "a": 100, "b": 100, "c": 100},
            {"cycle": 2, "a": 70, "b": 70, "c": 70},
            {"cycle": 4, "a": 70, "b": 70, "c": 70},
            {"cycle": 5, "a": 100, "b": 100, "c": 100},
        ],
    )
    events = stored_events(store)
    assert len(events) == 2
    assert events[0]["recovery_seen"] is False
    assert events[1]["recovery_seen"] is True


@pytest.fixture()
def store_factory(tmp_path):
    from app.store import Store

    return Store(tmp_path / "prop.sqlite3")
