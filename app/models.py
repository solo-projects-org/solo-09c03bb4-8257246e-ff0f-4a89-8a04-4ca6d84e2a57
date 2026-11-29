"""Pydantic request/response models for the voltage-sag API."""
from __future__ import annotations

import math
from typing import List, Optional

from pydantic import BaseModel, Field, field_validator

MAX_CYCLE = 9_223_372_036_854_775_807


def _validate_pct(value: float) -> float:
    if not math.isfinite(value) or not 0.0 <= value <= 200.0:
        raise ValueError("voltage percentage must be a finite number between 0 and 200")
    return value


class WaveformReading(BaseModel):
    """One cycle's three-phase RMS values, expressed as % of nominal."""

    cycle: int = Field(..., ge=0, le=MAX_CYCLE, description="整数周波号")
    va: float = Field(..., description="A 相有效值百分比")
    vb: float = Field(..., description="B 相有效值百分比")
    vc: float = Field(..., description="C 相有效值百分比")

    _check_values = field_validator("va", "vb", "vc")(_validate_pct)


class ReadingBatch(BaseModel):
    """Batch of readings to insert or correct for one feeder."""

    readings: List[WaveformReading] = Field(..., min_length=1)

    @field_validator("readings")
    @classmethod
    def _unique_cycles(cls, readings: List[WaveformReading]) -> List[WaveformReading]:
        seen = set()
        for reading in readings:
            if reading.cycle in seen:
                raise ValueError(f"duplicate cycle number in batch: {reading.cycle}")
            seen.add(reading.cycle)
        return readings


class PhaseVoltages(BaseModel):
    a: float
    b: float
    c: float


class SagEvent(BaseModel):
    first_cycle: int = Field(..., description="首计入周波（低于 90% 的第一个周波）")
    last_cycle: int = Field(..., description="末计入周波（最后一个计入的周波，回升周波不计入）")
    phases: PhaseVoltages = Field(..., description="各相在事件计入周波内的最低电压百分比")
    recovery_seen: bool = Field(..., description="事件结束前是否见到三相 >=92% 的回升")


class QueryResponse(BaseModel):
    feeder: str
    cycle_start: int
    cycle_end: int
    as_of_commit: int = Field(..., description="本次查询所基于的已提交版本号")
    events: List[SagEvent]


class RecomputeInfo(BaseModel):
    """Which cycles the batch's event recomputation actually touched."""

    first_cycle: int
    last_cycle: int
    left_anchor: Optional[int] = Field(
        None, description="左侧最近的未改动且三相均 >=92% 的周波"
    )
    right_anchor: Optional[int] = Field(
        None, description="右侧最近的未改动且三相均 >=92% 的周波"
    )
    left_boundary: str = Field(..., description="anchor | gap | data_start")
    right_boundary: str = Field(..., description="anchor | gap | data_end")
    cycles_read: int = Field(..., description="重算实际读取的明细周波数")
    cycles_replaced: int = Field(..., description="被删除并重算的事件数")


class BatchWriteResponse(BaseModel):
    feeder: str
    accepted: int
    inserted: List[int]
    corrected: List[int]
    unchanged: List[int] = Field(default_factory=list)
    commit_id: int
    recompute: List[RecomputeInfo] = Field(
        default_factory=list,
        description="本次重算涉及的区间（每段连续改动一个，未改动则空）",
    )
    events: List[SagEvent] = Field(
        default_factory=list, description="重算区间内的全部事件（含合并/拆分结果）"
    )


class FeederStats(BaseModel):
    feeder: str
    reading_count: int
    cycle_min: Optional[int] = None
    cycle_max: Optional[int] = None
    commit_id: int
    event_count: int
