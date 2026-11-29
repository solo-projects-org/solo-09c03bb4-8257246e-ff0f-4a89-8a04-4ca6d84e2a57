"""Storage-format optimisation: footprint, lazy migration, mixed-format reads.

The old (v1) format stores three rows per cycle in ``readings`` plus two
indexes; the new (v2) format stores one row per cycle in ``readings_v2`` with
the rowid as the only index.  These tests pin the space saving, the lazy
per-cycle migration, and that detection/recompute behave identically no
matter which format a cycle is stored in.
"""
from __future__ import annotations

import random
import sqlite3

import pytest

from app.engine import (
    apply_batch,
    detect_events,
    get_stats,
    query_events,
    rebuild_all,
)
from app.store import Store, detail_space_bytes

from legacyfmt import (
    create_legacy_db,
    expand,
    legacy_row_count,
    table_names,
    v2_row_count,
)


def r(a, b=None, c=None):
    b = a if b is None else b
    c = a if c is None else c
    return {"a": a, "b": b, "c": c}


def _measured_detail_bytes(path) -> tuple[int, dict[str, int]]:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        per_object = detail_space_bytes(conn)
        return sum(per_object.values()), per_object
    finally:
        conn.close()


def test_new_format_saves_at_least_30_percent_detail_space(tmp_path):
    """The acceptance benchmark: 10,000 consecutive cycles, old vs new DB."""
    cycles = range(1, 10_001)

    def val(c: int) -> float:
        # Non-integral values: both formats pay full 8-byte REALs per phase,
        # which is the conservative case for the new format.
        return 80.5 + (c % 37) * 0.25

    # Old empty database: frozen v1 schema, three rows per cycle.
    old_path = tmp_path / "old.sqlite3"
    create_legacy_db(old_path, [(c, p, val(c)) for c in cycles for p in "abc"])

    # New empty database: current Store write path, one row per cycle.
    new_path = tmp_path / "new.sqlite3"
    store = Store(new_path)
    apply_batch(
        store,
        [{"cycle": c, "a": val(c), "b": val(c), "c": val(c)} for c in cycles],
    )

    old_bytes, old_objects = _measured_detail_bytes(old_path)
    new_bytes, new_objects = _measured_detail_bytes(new_path)
    saving = 1 - new_bytes / old_bytes
    print(
        f"\n10,000 cycles detail+index: old={old_bytes} B {old_objects} "
        f"new={new_bytes} B {new_objects} saving={saving:.1%}"
    )
    assert old_bytes > 0 and new_bytes > 0
    assert saving >= 0.30, f"space saving {saving:.1%} below required 30%"


def test_old_database_opens_directly_and_serves_history(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    readings = {c: r(100.0) for c in range(1, 21)}
    for c in range(8, 13):
        readings[c] = {"a": 80.0, "b": 81.0, "c": 82.0}
    create_legacy_db(path, expand(readings))
    assert "readings_v2" not in table_names(path)  # genuinely a v1 file

    store = Store(path)  # opens in place, no migration pass
    stats, _ = get_stats(store, "L")
    assert stats["reading_count"] == 20
    assert stats["cycle_min"] == 1 and stats["cycle_max"] == 20

    rebuild_all(store)
    events, _ = query_events(store, 1, 20)
    assert len(events) == 1
    assert (events[0]["first_cycle"], events[0]["last_cycle"]) == (8, 12)
    assert events[0]["phases"] == {"a": 80.0, "b": 81.0, "c": 82.0}
    assert events[0]["recovery_seen"] is True
    # History is still stored as v1 rows; nothing was converted by reading.
    assert legacy_row_count(path, 8) == 3 and v2_row_count(path, 8) == 0


def test_only_written_cycles_are_converted(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    create_legacy_db(path, expand({c: r(100.0) for c in range(1, 11)}))
    store = Store(path)

    apply_batch(store, [{"cycle": 5, "a": 85.0, "b": 85.0, "c": 85.0}])

    # The written cycle keeps exactly one detail copy, in the new format.
    assert v2_row_count(path, 5) == 1
    assert legacy_row_count(path, 5) == 0
    # Untouched historical cycles stay in the old format, three rows each.
    for c in (1, 4, 6, 10):
        assert legacy_row_count(path, c) == 3
        assert v2_row_count(path, c) == 0


def test_receipt_classification_across_formats(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    create_legacy_db(
        path,
        expand({1: r(100.0), 2: {"a": 88.0, "b": 88.0}}),  # cycle 2: partial
    )
    store = Store(path)
    apply_batch(store, [{"cycle": 3, "a": 90.0, "b": 90.0, "c": 90.0}])  # v2 row

    summary, _ = apply_batch(
        store,
        [
            {"cycle": 1, "a": 100.0, "b": 100.0, "c": 100.0},  # == legacy -> 未改
            {"cycle": 2, "a": 95.0, "b": 95.0, "c": 95.0},     # was partial -> 补录
            {"cycle": 3, "a": 91.0, "b": 91.0, "c": 91.0},     # v2 changed -> 更正
            {"cycle": 4, "a": 92.0, "b": 92.0, "c": 92.0},     # brand new -> 补录
        ],
    )
    assert summary.unchanged == [1]
    assert summary.inserted == [2, 4]
    assert summary.corrected == [3]
    # Every written cycle — including the "unchanged" one — now has exactly
    # one detail copy, stored in v2.
    for c in (1, 2, 3, 4):
        assert v2_row_count(path, c) == 1
        assert legacy_row_count(path, c) == 0


def test_legacy_partial_cycle_is_a_gap(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    create_legacy_db(
        path,
        expand(
            {
                1: r(100.0),
                2: r(85.0),
                3: {"a": 84.0, "b": 84.0},  # missing phase -> cycle is a gap
                4: r(83.0),
                5: r(100.0),
            }
        ),
    )
    store = Store(path)
    stats, _ = get_stats(store, "L")
    # Distinct cycle numbers are counted even when incomplete (old semantic).
    assert stats["reading_count"] == 5

    rebuild_all(store)
    events, _ = query_events(store, 1, 5)
    # Cycle 3 does not join 2 and 4: two events, the first cut by the gap.
    assert [
        (e["first_cycle"], e["last_cycle"], e["recovery_seen"]) for e in events
    ] == [(2, 2, False), (4, 4, True)]


def test_gap_fill_merges_sag_across_formats_incremental_and_full(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    readings = {c: r(100.0) for c in range(1, 31)}
    for c in range(10, 21):
        readings[c] = r(80.0)
    del readings[15]  # missing cycle splits the sag in the legacy data
    create_legacy_db(path, expand(readings))

    store = Store(path)
    rebuild_all(store)
    before, _ = query_events(store, 1, 30)
    assert [
        (e["first_cycle"], e["last_cycle"], e["recovery_seen"]) for e in before
    ] == [(10, 14, False), (16, 20, True)]

    # Fill the gap through the normal write path -> the cycle lands in v2.
    summary, _ = apply_batch(
        store, [{"cycle": 15, "a": 80.0, "b": 80.0, "c": 80.0}]
    )
    assert summary.inserted == [15]
    # The merged event now genuinely spans both storage formats.
    assert v2_row_count(path, 15) == 1
    assert legacy_row_count(path, 10) == 3 and v2_row_count(path, 10) == 0

    expected = [
        {
            "first_cycle": 10,
            "last_cycle": 20,
            "phases": {"a": 80.0, "b": 80.0, "c": 80.0},
            "recovery_seen": True,
        }
    ]
    # Incremental recompute (ran inside apply_batch) sees one complete event.
    after_write, _ = query_events(store, 1, 30)
    assert after_write == expected
    # A full recompute returns the very same complete event.
    rebuild_all(store)
    after_rebuild, _ = query_events(store, 1, 30)
    assert after_rebuild == expected
    # A query hitting only the middle still returns the whole event.
    mid, _ = query_events(store, 14, 16)
    assert mid == expected


def test_failed_batch_rolls_back_readings_events_and_commit(tmp_path, monkeypatch):
    path = tmp_path / "legacy.sqlite3"
    create_legacy_db(
        path,
        expand({1: r(100.0), 2: r(85.0), 3: r(90.0), 4: r(100.0), 5: r(100.0)}),
    )
    store = Store(path)
    rebuild_all(store)
    before, commit_before = query_events(store, 1, 5)
    assert len(before) == 1

    import app.engine as engine

    def boom(conn, window, readings):
        raise RuntimeError("simulated failure during recompute")

    monkeypatch.setattr(engine, "_replace_events", boom)
    with pytest.raises(RuntimeError):
        apply_batch(
            store,
            [
                {"cycle": 2, "a": 100.0, "b": 100.0, "c": 100.0},  # -> v2 convert
                {"cycle": 6, "a": 80.0, "b": 80.0, "c": 80.0},     # -> new v2 row
            ],
        )

    after, commit_after = query_events(store, 1, 6)
    assert after == before               # events unchanged
    assert commit_after == commit_before  # commit number not advanced
    # Readings rolled back in both formats: cycle 2 still legacy-only,
    # cycle 6 absent everywhere.
    assert legacy_row_count(path, 2) == 3 and v2_row_count(path, 2) == 0
    assert legacy_row_count(path, 6) == 0 and v2_row_count(path, 6) == 0


def test_three_phase_values_keep_full_precision(tmp_path):
    store = Store(tmp_path / "p.sqlite3")
    batch = [
        {"cycle": 1, "a": 87.12345678901234, "b": 0.1 + 0.2, "c": 199.99999999999997},
        {"cycle": 2, "a": 1e-9, "b": 90.00000000000001, "c": 91.99999999999999},
    ]
    apply_batch(store, batch)
    stored, _ = store.read(lambda conn: Store.readings_for_cycles(conn, [1, 2]))
    for reading in batch:
        got = stored[reading["cycle"]]
        assert got == {"a": reading["a"], "b": reading["b"], "c": reading["c"]}


def test_mixed_format_incremental_matches_brute_force(tmp_path):
    """Random writes over a legacy-seeded DB: after a baseline rebuild, every
    batch keeps the stored events equal to a full re-detection over the
    merged (v1+v2) view, and every written cycle keeps one detail copy."""
    rng = random.Random(20261129)
    levels = [60.0, 78.0, 85.0, 89.0, 90.0, 91.0, 92.0, 95.0, 100.0]

    # Legacy seed: a mix of complete, partial and missing cycles in 1..60.
    rows = []
    for c in range(1, 61):
        roll = rng.random()
        if roll < 0.15:
            continue  # missing cycle
        phases = (
            rng.sample(("a", "b", "c"), rng.choice((1, 2)))
            if roll < 0.25
            else ("a", "b", "c")
        )
        rows.extend((c, p, rng.choice(levels)) for p in phases)
    path = tmp_path / "mixed.sqlite3"
    create_legacy_db(path, rows)
    store = Store(path)

    def brute_force():
        merged, _ = store.read(
            lambda conn: Store.readings_in_range(conn, 0, 10**9)
        )
        return [e.as_dict() for e in detect_events(merged)]

    # Baseline: a full rebuild over the untouched legacy file must already
    # match brute-force detection of the merged view.
    rebuild_all(store)
    stored, _ = query_events(store, 0, 10**9)
    assert stored == brute_force()

    written: set[int] = set()
    for step in range(60):
        cycles = rng.sample(range(1, 61), rng.randint(1, 8))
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
        written.update(cycles)

        expected = brute_force()
        stored, _ = query_events(store, 0, 10**9)
        assert stored == expected, f"diverged at step {step}"

    # Full recompute agrees as well, and conversion kept one copy per cycle.
    rebuild_all(store)
    rebuilt, _ = query_events(store, 0, 10**9)
    assert rebuilt == expected
    for cycle in written:
        assert v2_row_count(path, cycle) == 1
        assert legacy_row_count(path, cycle) == 0


def test_old_database_served_over_http(tmp_path, monkeypatch):
    """An untouched v1 file works through the real API end to end."""
    monkeypatch.setenv("SAG_DATA_DIR", str(tmp_path))
    from fastapi.testclient import TestClient

    from app.main import create_app

    readings = {c: r(100.0) for c in range(1, 31)}
    for c in range(10, 21):
        readings[c] = r(80.0)
    del readings[15]
    create_legacy_db(tmp_path / "OLD.sqlite3", expand(readings))

    with TestClient(create_app()) as client:
        assert client.post("/api/feeders/OLD/rebuild").status_code == 200
        q = client.get("/api/feeders/OLD/events", params={"start": 1, "end": 30})
        assert q.status_code == 200
        assert [(e["first_cycle"], e["last_cycle"]) for e in q.json()["events"]] == [
            (10, 14),
            (16, 20),
        ]

        # Fill the gap over HTTP; the receipt reports a 补录 (insert).
        resp = client.post(
            "/api/feeders/OLD/readings",
            json={"readings": [{"cycle": 15, "va": 80.0, "vb": 80.0, "vc": 80.0}]},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["inserted"] == [15]
        assert body["events"] == [
            {
                "first_cycle": 10,
                "last_cycle": 20,
                "phases": {"a": 80.0, "b": 80.0, "c": 80.0},
                "recovery_seen": True,
            }
        ]

        q = client.get("/api/feeders/OLD/events", params={"start": 14, "end": 16})
        assert q.json()["events"] == body["events"]
        stats = client.get("/api/feeders/OLD/stats").json()
        assert stats["reading_count"] == 30
