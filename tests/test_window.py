"""Incremental recomputation must read only the changed neighbourhood.

These tests assert on the reported recompute windows rather than timing, so
they are deterministic: a correction inside a sag must not read the whole
feeder history, only the nearest unchanged >=92% cycles on both sides and the
detail between them.
"""
from __future__ import annotations

import pytest

from app.engine import apply_batch, query_events
from app.store import Store


def R(v):
    return {"va": v, "vb": v, "vc": v}


@pytest.fixture()
def store(tmp_path):
    return Store(tmp_path / "w.sqlite3")


def test_large_feeder_edit_reads_only_local_detail(store):
    # 10,000 cycles: two sags at 2000..2100 and 8000..8100, all else nominal.
    apply_batch(store, [
        {"cycle": c, "a": 100, "b": 100, "c": 100} for c in range(1, 10_001)
    ])
    apply_batch(store, [
        {"cycle": c, "a": 80, "b": 80, "c": 80} for c in range(2000, 2101)
    ])
    apply_batch(store, [
        {"cycle": c, "a": 80, "b": 80, "c": 80} for c in range(8000, 8101)
    ])

    summary, _ = apply_batch(store, [
        {"cycle": 2050, "a": 70, "b": 70, "c": 70},
        {"cycle": 8050, "a": 75, "b": 75, "c": 75},
    ])
    assert len(summary.windows) == 2
    first, second = summary.windows
    # Each window is the two unchanged clean boundary cycles plus the sag.
    assert (first.first_cycle, first.last_cycle) == (1999, 2101)
    assert (second.first_cycle, second.last_cycle) == (7999, 8101)
    assert first.cycles_read == 103 and second.cycles_read == 103
    assert summary.cycles_read == 206  # not anywhere near 10,000

    events, commit = query_events(store, 1, 10_000)
    assert len(events) == 2
    assert events[0]["phases"]["a"] == 70
    assert events[1]["phases"]["a"] == 75


def test_batch_bracketed_by_clean_cycles_reads_only_that_span(store):
    apply_batch(store, [
        {"cycle": c, "a": 100, "b": 100, "c": 100} for c in range(1, 51)
    ])
    # Mid-sag correction: the sag itself makes both sides dirty, so the scan
    # walks to the nearest unchanged clean cycles (9 and 21).
    apply_batch(store, [
        {"cycle": c, "a": 80, "b": 80, "c": 80} for c in range(10, 21)
    ])
    summary, _ = apply_batch(store, [
        {"cycle": 15, "a": 60, "b": 60, "c": 60}
    ])
    assert len(summary.windows) == 1
    window = summary.windows[0]
    assert window.left_anchor == 9
    assert window.right_anchor == 21
    assert summary.cycles_read == 13
    assert window.events_replaced == 1

    events, _ = query_events(store, 1, 50)
    assert events[0]["first_cycle"] == 10
    assert events[0]["last_cycle"] == 20
    assert events[0]["phases"] == {"a": 60, "b": 60, "c": 60}


def test_unrelated_far_batch_does_not_touch_other_events(store):
    apply_batch(store, [
        {"cycle": c, "a": 100, "b": 100, "c": 100} for c in range(1, 101)
    ])
    apply_batch(store, [
        {"cycle": c, "a": 85, "b": 85, "c": 85} for c in range(20, 31)
    ])
    apply_batch(store, [
        {"cycle": c, "a": 85, "b": 85, "c": 85} for c in range(70, 81)
    ])
    summary, _ = apply_batch(store, [
        {"cycle": 25, "a": 80, "b": 80, "c": 80}
    ])
    assert len(summary.windows) == 1
    assert summary.windows[0].events_replaced == 1
    events, _ = query_events(store, 1, 100)
    assert len(events) == 2
    assert events[1]["first_cycle"] == 70 and events[1]["last_cycle"] == 80
