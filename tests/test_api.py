"""HTTP-level tests via FastAPI TestClient."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("SAG_DATA_DIR", str(tmp_path))
    from app.main import create_app

    with TestClient(create_app()) as c:
        yield c


def r(a, b=None, c=None):
    b = a if b is None else b
    c = a if c is None else c
    return {"a": a, "b": b, "c": c}


def post(client, feeder, readings, expect=200):
    body = {
        "readings": [
            {"cycle": cyc, "va": v["a"], "vb": v["b"], "vc": v["c"]}
            for cyc, v in readings.items()
        ]
    }
    resp = client.post(f"/api/feeders/{feeder}/readings", json=body)
    assert resp.status_code == expect, resp.text
    return resp.json() if expect == 200 else resp


def get(client, feeder, start, end, expect=200):
    resp = client.get(
        f"/api/feeders/{feeder}/events", params={"start": start, "end": end}
    )
    assert resp.status_code == expect, resp.text
    return resp.json() if expect == 200 else resp


def test_health_and_openapi(client):
    assert client.get("/health").json() == {"status": "ok"}
    spec = client.get("/openapi.json").json()
    assert "/api/feeders/{feeder}/events" in spec["paths"]


def test_before_and_after_correction_flow(client):
    # Seed a clean feeder baseline (100%).
    post(client, "F1", {c: r(100) for c in range(1, 16)})

    # ---- before correction ---------------------------------------------
    before = post(client, "F1", {6: r(80), 7: r(78, 85, 95), 8: r(95)})
    assert before["corrected"] == [6, 7, 8]
    assert before["accepted"] == 3
    assert before["commit_id"] == 2
    assert len(before["events"]) == 1
    assert before["events"][0]["first_cycle"] == 6
    assert before["events"][0]["last_cycle"] == 7
    assert before["events"][0]["phases"] == {"a": 78, "b": 80, "c": 80}
    assert before["events"][0]["recovery_seen"] is True

    q = get(client, "F1", 1, 20)
    assert q["as_of_commit"] == 2
    assert len(q["events"]) == 1

    # Query intersecting only the tail of the event still returns the whole one.
    q = get(client, "F1", 7, 7)
    assert q["events"] == before["events"]

    # ---- correct cycle 6 upward; the event now starts at cycle 7 --------
    after = post(client, "F1", {6: r(100)})
    assert after["corrected"] == [6]
    assert after["commit_id"] == 3
    assert len(after["events"]) == 1
    assert after["events"][0]["first_cycle"] == 7
    q = get(client, "F1", 1, 20)
    assert len(q["events"]) == 1
    assert q["events"][0]["first_cycle"] == 7
    assert q["as_of_commit"] == 3


def test_batch_validation_rejects_duplicates(client):
    body = {
        "readings": [
            {"cycle": 3, "va": 80, "vb": 80, "vc": 80},
            {"cycle": 3, "va": 90, "vb": 90, "vc": 90},
        ]
    }
    resp = client.post("/api/feeders/F2/readings", json=body)
    assert resp.status_code == 422


def test_out_of_range_voltage_rejected(client):
    body = {"readings": [{"cycle": 3, "va": 250, "vb": 80, "vc": 80}]}
    resp = client.post("/api/feeders/F2/readings", json=body)
    assert resp.status_code == 422


def test_bad_range(client):
    assert get(client, "F1", 10, 5, expect=422).status_code == 422
    assert get(client, "F1", -1, 5, expect=422).status_code == 422


def test_invalid_feeder_name(client):
    resp = client.post(
        "/api/feeders/bad%20name/readings",
        json={"readings": [{"cycle": 1, "va": 100, "vb": 100, "vc": 100}]},
    )
    assert resp.status_code == 422


def test_gap_and_tail_semantics_over_http(client):
    post(client, "F3", {1: r(100), 2: r(85), 3: r(84)})
    tail = get(client, "F3", 1, 3)
    assert len(tail["events"]) == 1
    assert tail["events"][0]["recovery_seen"] is False

    post(client, "F3", {5: r(86), 6: r(95)})
    q = get(client, "F3", 1, 10)
    assert len(q["events"]) == 2
    assert q["events"][0]["recovery_seen"] is False  # gap after cycle 3
    assert q["events"][1]["first_cycle"] == 5
    assert q["events"][1]["recovery_seen"] is True


def test_stats_and_commit(client):
    post(client, "F4", {1: r(100), 2: r(85), 3: r(95)})
    stats = client.get("/api/feeders/F4/stats").json()
    assert stats["reading_count"] == 3
    assert stats["cycle_min"] == 1 and stats["cycle_max"] == 3
    assert stats["event_count"] == 1
    assert client.get("/api/feeders/F4/commit").json()["commit_id"] == stats["commit_id"]


def test_isolated_feeders(client):
    post(client, "A", {1: r(80)})
    post(client, "B", {1: r(100)})
    assert len(get(client,"A",1,1)["events"]) == 1
    assert get(client,"B",1,1)["events"] == []
