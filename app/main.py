"""FastAPI application: per-feeder sag storage and interval queries."""
from __future__ import annotations

import logging
import os
import re
import threading
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query

from .engine import apply_batch, get_stats, query_events, rebuild_all
from .models import (
    BatchWriteResponse,
    FeederStats,
    QueryResponse,
    ReadingBatch,
    RecomputeInfo,
    SagEvent,
)
from .store import Store

log = logging.getLogger("sag.api")

FEEDER_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def _db_path(feeder: str) -> str:
    base = os.environ.get("SAG_DATA_DIR", "/data")
    return os.path.join(base, f"{feeder}.sqlite3")


_STORES: dict[str, Store] = {}
_STORES_LOCK = threading.Lock()


def _get_store(feeder: str) -> Store:
    if not FEEDER_RE.fullmatch(feeder):
        raise HTTPException(status_code=422, detail="invalid feeder name")
    path = os.path.abspath(_db_path(feeder))
    # Cache stores so concurrent writers in this process share one write lock;
    # SQLite still serialises across worker processes. Keyed by resolved path
    # so tests (or a changed SAG_DATA_DIR) never reuse a stale store.
    with _STORES_LOCK:
        store = _STORES.get(path)
        if store is None:
            store = Store(path)
            _STORES[path] = store
        return store


def create_app() -> FastAPI:
    app = FastAPI(
        title="Voltage Sag API",
        version="1.0.0",
        description=(
            "三相电压有效值（额定百分比）按整数周波号保存；"
            "任一相 <90% 开始暂降，三相均 >=92% 结束（回升周波不计入）。"
        ),
    )

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.post(
        "/api/feeders/{feeder}/readings",
        response_model=BatchWriteResponse,
        summary="批量补录/更正读数并增量重算事件",
        description=(
            "一次事务内写入所有读数并重算受影响事件。"
            "任一周波写入或重算失败则整体回滚，原读数和事件保持不变。"
            "两侧均为未改动且三相 >=92% 的周波时，重算明细只覆盖这两个周波之间的区间。"
        ),
    )
    def write_readings(feeder: str, batch: ReadingBatch) -> BatchWriteResponse:
        store = _get_store(feeder)
        payload = [
            {"cycle": r.cycle, "a": r.va, "b": r.vb, "c": r.vc}
            for r in batch.readings
        ]
        try:
            summary, commit_id = apply_batch(store, payload)
        except Exception as exc:  # noqa: BLE001
            log.exception("batch rejected for feeder %s", feeder)
            raise HTTPException(
                status_code=500,
                detail=f"batch rejected; no changes committed: {exc}",
            ) from exc
        recompute = [
            RecomputeInfo(
                first_cycle=w.first_cycle,
                last_cycle=w.last_cycle,
                left_anchor=w.left_anchor,
                right_anchor=w.right_anchor,
                left_boundary=w.left_boundary,
                right_boundary=w.right_boundary,
                cycles_read=w.cycles_read,
                cycles_replaced=w.events_replaced,
            )
            for w in summary.windows
        ]
        return BatchWriteResponse(
            feeder=feeder,
            accepted=summary.accepted,
            inserted=summary.inserted,
            corrected=summary.corrected,
            unchanged=summary.unchanged,
            commit_id=commit_id,
            recompute=recompute,
            events=[SagEvent(**e) for e in summary.events],
        )

    @app.get(
        "/api/feeders/{feeder}/events",
        response_model=QueryResponse,
        summary="按周波号区间查询与该区间相交的完整暂降事件",
        description=(
            "返回所有与 [start, end] 相交的完整事件（含首末计入周波、"
            "各相最低电压、是否见到回升）。单次查询基于同一已提交快照。"
        ),
    )
    def list_events(
        feeder: str,
        start: Annotated[int, Query(ge=0, description="区间起始周波号（含）")],
        end: Annotated[int, Query(ge=0, description="区间结束周波号（含）")],
    ) -> QueryResponse:
        if start > end:
            raise HTTPException(status_code=422, detail="start must not exceed end")
        store = _get_store(feeder)
        events, commit_id = query_events(store, start, end)
        return QueryResponse(
            feeder=feeder,
            cycle_start=start,
            cycle_end=end,
            as_of_commit=commit_id,
            events=[SagEvent(**e) for e in events],
        )

    @app.get(
        "/api/feeders/{feeder}/stats",
        response_model=FeederStats,
        summary="查询该馈线已存周波范围与事件数",
    )
    def stats(feeder: str) -> FeederStats:
        store = _get_store(feeder)
        data, commit_id = get_stats(store, feeder)
        return FeederStats(commit_id=commit_id, **data)

    @app.post(
        "/api/feeders/{feeder}/rebuild",
        summary="全量重算事件（运维/校验用）",
    )
    def rebuild(feeder: str) -> dict:
        store = _get_store(feeder)
        event_count, commit_id = rebuild_all(store)
        return {"feeder": feeder, "event_count": event_count, "commit_id": commit_id}

    @app.get("/api/feeders/{feeder}/commit", summary="当前已提交版本号")
    def commit(feeder: str) -> dict:
        store = _get_store(feeder)
        _, commit_id = store.read(lambda conn: None)
        return {"feeder": feeder, "commit_id": commit_id}

    return app


app = create_app()
