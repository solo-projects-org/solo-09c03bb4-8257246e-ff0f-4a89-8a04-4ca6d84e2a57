"""Concurrency and snapshot-consistency tests.

These hit a real in-process Uvicorn server with threads so the FastAPI app,
SQLite connections and the writer lock all run as they would in production.
"""
from __future__ import annotations

import json
import socket
import threading
import time
import urllib.request

import pytest
import uvicorn


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture()
def server(tmp_path, monkeypatch):
    monkeypatch.setenv("SAG_DATA_DIR", str(tmp_path))
    from app.main import create_app

    port = _free_port()
    config = uvicorn.Config(
        create_app(), host="127.0.0.1", port=port, log_level="warning", workers=1
    )
    srv = uvicorn.Server(config)
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    for _ in range(100):
        if srv.started:
            break
        time.sleep(0.05)
    else:
        raise RuntimeError("server did not start")
    base = f"http://127.0.0.1:{port}"
    yield base
    srv.should_exit = True
    thread.join(timeout=5)


def _request(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        url, data=data, method=method, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def _batch(cycles_values):
    return {
        "readings": [
            {"cycle": c, "va": v[0], "vb": v[1], "vc": v[2]}
            for c, v in cycles_values.items()
        ]
    }


def test_concurrent_corrections_keep_events_consistent(server):
    # Baseline: 200 cycles of nominal voltage.
    _request(
        "POST",
        f"{server}/api/feeders/LOAD/readings",
        _batch({c: (100, 100, 100) for c in range(1, 201)}),
    )

    errors = []
    anomalies = []

    def writer(seed):
        try:
            for i in range(20):
                cycle = 50 + seed * 20 + (i % 10)
                value = 85 if (seed + i) % 2 else 94
                _request(
                    "POST",
                    f"{server}/api/feeders/LOAD/readings",
                    _batch({cycle: (value, value, value)}),
                )
        except Exception as exc:  # pragma: no cover - failure reporting
            errors.append(exc)

    def reader():
        try:
            for _ in range(40):
                body = _request(
                    "GET", f"{server}/api/feeders/LOAD/events?start=1&end=200"
                )
                events = body["events"]
                commit = body["as_of_commit"]
                # Structural invariants: ordered, non-overlapping, sane limits.
                previous_end = 0
                for event in events:
                    assert event["first_cycle"] < event["last_cycle"] or (
                        event["first_cycle"] == event["last_cycle"]
                    )
                    assert event["first_cycle"] > previous_end, (commit, events)
                    assert event["last_cycle"] >= event["first_cycle"]
                    assert min(event["phases"].values()) < 90
                    assert all(0 <= v <= 200 for v in event["phases"].values())
                    previous_end = event["last_cycle"]
        except Exception as exc:
            anomalies.append(exc)

    threads = [threading.Thread(target=writer, args=(s,)) for s in range(5)]
    threads += [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, errors
    assert not anomalies, anomalies

    final = _request("GET", f"{server}/api/feeders/LOAD/events?start=1&end=200")
    previous_end = 0
    for event in final["events"]:
        assert event["first_cycle"] > previous_end
        previous_end = event["last_cycle"]


def test_readers_never_see_partial_batch(server):
    _request(
        "POST",
        f"{server}/api/feeders/SNAP/readings",
        _batch({c: (100, 100, 100) for c in range(1, 101)}),
    )
    stop = threading.Event()
    seen = []

    def reader():
        while not stop.is_set():
            body = _request("GET", f"{server}/api/feeders/SNAP/events?start=1&end=100")
            for event in body["events"]:
                # A batch either creates the whole sag or none of it; a torn
                # read would show a 1-cycle event or a wrong deep minimum.
                seen.append((body["as_of_commit"], event["first_cycle"], event["last_cycle"]))

    t = threading.Thread(target=reader)
    t.start()
    for commit in range(10):
        _request(
            "POST",
            f"{server}/api/feeders/SNAP/readings",
            _batch({c: (70, 70, 70) for c in range(10, 20)}),
        )
        _request(
            "POST",
            f"{server}/api/feeders/SNAP/readings",
            _batch({c: (100, 100, 100) for c in range(10, 20)}),
        )
    stop.set()
    t.join()
    for _, first, last in seen:
        assert (first, last) == (10, 19), (first, last)
