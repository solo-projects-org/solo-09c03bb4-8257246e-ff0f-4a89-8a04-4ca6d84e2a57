"""Detection/recompute tests (pure engine + SQLite, no HTTP)."""
from __future__ import annotations

import pytest

from app.engine import detect_events, apply_batch, query_events
from app.store import Store


def r(a, b=None, c=None):
    b = a if b is None else b
    c = a if c is None else c
    return {"a": a, "b": b, "c": c}


@pytest.fixture()
def store(tmp_path):
    return Store(tmp_path / "feeder.sqlite3")


def write(store, readings):
    payload = [
        {"cycle": cycle, "a": v["a"], "b": v["b"], "c": v["c"]}
        for cycle, v in readings.items()
    ]
    return apply_batch(store, payload)


def test_start_and_end_thresholds_and_recovery_excluded():
    readings = {
        1: r(100),
        2: r(88),
        3: r(91),
        4: r(93),
        5: r(89, 95, 95),
        6: r(100),
    }
    events = detect_events(readings)
    assert len(events) == 2
    assert (events[0].first_cycle, events[0].last_cycle) == (2, 3)
    assert events[0].recovery_seen is True
    # 91% is >=90 but <92: keeps the event active and is counted.
    assert events[0].min_a == 88
    # 93% all-phase recovery ends the second event and is excluded.
    assert (events[1].first_cycle, events[1].last_cycle) == (5, 5)
    assert events[1].recovery_seen is True


def test_gap_closes_event_without_recovery_and_restart_after_gap():
    readings = {1: r(100), 2: r(85), 3: r(84), 5: r(86), 6: r(95)}
    events = detect_events(readings)
    assert len(events) == 2
    assert events[0].first_cycle == 2 and events[0].last_cycle == 3
    assert events[0].recovery_seen is False  # gap at cycle 4
    # After the gap detection re-judges: cycle 5 starts a new event.
    assert events[1].first_cycle == 5 and events[1].last_cycle == 5
    assert events[1].recovery_seen is True


def test_end_of_readings_marks_in_progress_event_unrecovered():
    readings = {1: r(100), 2: r(85), 3: r(86)}
    events = detect_events(readings)
    assert len(events) == 1
    assert events[0].recovery_seen is False
    assert events[0].last_cycle == 3


def test_per_phase_minima_across_event():
    readings = {1: r(100), 2: r(89, 60, 95), 3: r(70, 95, 85), 4: r(99)}
    events = detect_events(readings)
    assert events[0].min_a == 70
    assert events[0].min_b == 60
    assert events[0].min_c == 85
    assert (events[0].first_cycle, events[0].last_cycle) == (2, 3)


def test_query_returns_full_events_intersecting_interval(store):
    write(store, {c: r(100) for c in range(1, 21)})
    write(store, {5: r(80), 6: r(70), 7: r(95)})
    write(store, {15: r(100, 88, 100), 16: r(100, 89, 100), 17: r(100, 100, 100)})

    # Query a tiny slice in the middle of the first event.
    events, commit = query_events(store, 6, 6)
    assert commit >= 1
    assert len(events) == 1
    assert events[0]["first_cycle"] == 5
    assert events[0]["last_cycle"] == 6
    assert events[0]["phases"] == {"a": 70, "b": 70, "c": 70}
    assert events[0]["recovery_seen"] is True

    # Interval covering both events returns both.
    both, _ = query_events(store, 1, 40)
    assert len(both) == 2


def test_correction_merges_two_events_into_one(store):
    write(store, {1: r(100), 3: r(100), 5: r(100)})
    write(store, {2: r(85), 4: r(85)})
    events, _ = query_events(store, 1, 10)
    assert len(events) == 2

    # Correct the separating recovery cycle to also sag: the two events merge.
    summary, _ = write(store, {3: r(85)})
    assert summary.corrected == [3]
    merged, _ = query_events(store, 1, 10)
    assert len(merged) == 1
    assert (merged[0]["first_cycle"], merged[0]["last_cycle"]) == (2, 4)


def test_correction_splits_event_into_two(store):
    write(store, {c: r(100) for c in range(1, 8)})
    write(store, {2: r(85), 3: r(85), 4: r(85), 5: r(85), 6: r(85)})
    events, _ = query_events(store, 1, 10)
    assert len(events) == 1

    # Insert a recovery cycle into the middle -> event splits into two.
    summary, _ = write(store, {4: r(95)})
    split, _ = query_events(store, 1, 10)
    assert len(split) == 2
    assert (split[0]["first_cycle"], split[0]["last_cycle"]) == (2, 3)
    assert (split[1]["first_cycle"], split[1]["last_cycle"]) == (5, 6)
    assert split[0]["recovery_seen"] is True
    assert split[1]["recovery_seen"] is True


def test_correction_that_erases_event(store):
    write(store, {c: r(100) for c in range(1, 9)})
    write(store, {4: r(85), 5: r(86)})
    events, _ = query_events(store, 1, 10)
    assert len(events) == 1

    write(store, {4: r(100), 5: r(100)})
    gone, _ = query_events(store, 1, 10)
    assert gone == []


def test_insert_at_data_end_can_extend_unrecovered_event(store):
    write(store, {1: r(100), 2: r(85)})
    events, _ = query_events(store, 1, 2)
    assert len(events) == 1 and events[0]["recovery_seen"] is False

    # Adding around the tail: the event stays open because no recovery exists.
    write(store, {3: r(87)})
    tail, _ = query_events(store, 1, 3)
    assert len(tail) == 1
    assert tail[0]["last_cycle"] == 3
    assert tail[0]["recovery_seen"] is False

    # A full recovery after it closes the event and is not counted.
    write(store, {4: r(93)})
    closed, _ = query_events(store, 1, 4)
    assert closed[0]["last_cycle"] == 3
    assert closed[0]["recovery_seen"] is True


def test_recompute_window_is_bounded_by_clean_anchors(store):
    write(store, {c: r(100) for c in range(1, 41)})
    write(store, {c: r(80) for c in range(10, 21)})
    write(store, {c: r(85) for c in range(30, 36)})

    summary, _ = write(store, {15: r(75), 33: r(77)})
    # Two separate runs of edits -> two windows, each bounded on both sides
    # by the nearest unchanged all-phases->=92% cycle.
    assert len(summary.windows) == 2
    left, right = summary.windows
    assert left.left_boundary == left.right_boundary == "anchor"
    assert left.left_anchor == 9 and left.right_anchor == 21
    assert left.first_cycle == 9 and left.last_cycle == 21
    assert right.left_anchor == 29 and right.right_anchor == 36
    assert right.first_cycle == 29 and right.last_cycle == 36
    # Detail read confined to those windows only (13 + 8 cycles).
    assert summary.cycles_read == 21


def test_edit_inside_one_sag_reads_neighbouring_clean_cycles(store):
    write(store, {c: r(100) for c in range(1, 21)})
    summary, commit = write(store, {10: r(80), 11: r(80), 12: r(80)})
    window = summary.window
    assert window.left_anchor == 9 and window.right_anchor == 13
    assert window.first_cycle == 9 and window.last_cycle == 13
    assert summary.cycles_read == 5
    events, _ = query_events(store, 1, 20)
    assert events[0]["first_cycle"] == 10 and events[0]["last_cycle"] == 12


def test_failed_batch_keeps_readings_and_events(store, monkeypatch):
    write(store, {1: r(100), 2: r(85), 3: r(90), 4: r(100)})
    before, commit_before = query_events(store, 1, 10)
    assert len(before) == 1

    import app.engine as engine

    def boom(conn, window, readings):
        raise RuntimeError("simulated failure during recompute")

    monkeypatch.setattr(engine, "_replace_events", boom)
    with pytest.raises(RuntimeError):
        write(store, {2: r(100), 5: r(80)})

    after, commit_after = query_events(store, 1, 10)
    assert after == before
    assert commit_after == commit_before  # nothing committed
