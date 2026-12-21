"""Pydantic request/response models for the web console API.

Trigger shapes are the console's public vocabulary and are translated to and
from taskflow's persisted trigger specs in :mod:`taskflow.webadmin.service`::

    {"kind": "cron", "expr": "*/5 * * * *", "timezone": "UTC"}
    {"kind": "interval", "seconds": 60}
    {"kind": "once", "run_at": "2026-12-31T23:00:00Z"}
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

__all__ = [
    "CronTriggerIn",
    "ErrorResponse",
    "HealthInfo",
    "IntervalTriggerIn",
    "OnceTriggerIn",
    "PageMeta",
    "RunInfo",
    "RunPage",
    "ScheduleCounters",
    "ScheduleCreate",
    "ScheduleInfo",
    "SchedulePage",
    "SchedulePatch",
    "ScheduleStats",
    "StatsInfo",
    "TaskInfo",
    "TriggerIn",
    "UpcomingRun",
]

MisfirePolicy = Literal["skip", "fire_once", "fire_latest", "fire_all"]
OverlapPolicy = Literal["allow", "forbid", "replace", "queue", "coalesce"]


class _StrictModel(BaseModel):
    """Reject unknown fields so typos surface as validation errors."""

    model_config = ConfigDict(extra="forbid")


# --------------------------------------------------------------------- #
# Triggers
# --------------------------------------------------------------------- #
class CronTriggerIn(_StrictModel):
    kind: Literal["cron"]
    expr: str = Field(description="Five-field cron expression, e.g. '*/5 * * * *'.")
    timezone: str = "UTC"

    @field_validator("expr")
    @classmethod
    def _non_empty_expr(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("cron expression must not be empty")
        return value


class IntervalTriggerIn(_StrictModel):
    kind: Literal["interval"]
    seconds: float = Field(gt=0, description="Seconds between fires.")
    fixed_rate: bool = Field(
        default=True,
        description="True keeps a fixed grid; false measures from the previous fire.",
    )


class OnceTriggerIn(_StrictModel):
    kind: Literal["once"]
    run_at: datetime = Field(description="ISO-8601 instant; naive values are treated as UTC.")


TriggerIn = Annotated[
    CronTriggerIn | IntervalTriggerIn | OnceTriggerIn,
    Field(discriminator="kind"),
]


# --------------------------------------------------------------------- #
# Requests
# --------------------------------------------------------------------- #
class ScheduleCreate(_StrictModel):
    task_name: str = Field(min_length=1)
    trigger: TriggerIn
    args: list[Any] = Field(default_factory=list)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    queue: str | None = None
    description: str | None = None
    max_runs: int | None = Field(default=None, gt=0)
    misfire_policy: MisfirePolicy | None = None
    overlap_policy: OverlapPolicy | None = None

    @field_validator("task_name")
    @classmethod
    def _non_empty_task_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("task_name must not be empty")
        return value


class SchedulePatch(_StrictModel):
    trigger: TriggerIn | None = None
    queue: str | None = None
    description: str | None = None
    max_runs: int | None = Field(default=None, gt=0)
    misfire_policy: MisfirePolicy | None = None
    enabled: bool | None = None


# --------------------------------------------------------------------- #
# Responses
# --------------------------------------------------------------------- #
class ErrorDetail(BaseModel):
    code: str
    message: str
    hint: str | None = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


class PageMeta(BaseModel):
    """Pagination metadata returned with every list endpoint."""

    limit: int
    offset: int
    total: int


class HealthInfo(BaseModel):
    status: str
    version: str
    scheduler_running: bool
    database: str


class TaskInfo(BaseModel):
    name: str
    queue: str
    description: str | None = None


class ScheduleStats(BaseModel):
    run_count: int
    last_fire_at: datetime | None = None


class ScheduleInfo(BaseModel):
    id: str
    task_name: str
    trigger: dict[str, Any]
    enabled: bool
    status: str
    next_fire_at: datetime | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    queue: str
    description: str | None = None
    stats: ScheduleStats


class RunInfo(BaseModel):
    id: str
    schedule_id: str | None = None
    task_name: str
    status: str
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    error: str | None = None
    # Extra context that exists on the invocation record (never inferred).
    queue: str
    attempts: int


class SchedulePage(BaseModel):
    """One page of schedules plus pagination metadata."""

    data: list[ScheduleInfo]
    meta: PageMeta


class RunPage(BaseModel):
    """One page of runs plus pagination metadata."""

    data: list[RunInfo]
    meta: PageMeta


class ScheduleCounters(BaseModel):
    total: int
    by_status: dict[str, int]


class RunCounters(BaseModel):
    total: int
    by_status: dict[str, int]


class UpcomingRun(BaseModel):
    schedule_id: str
    task_name: str
    next_fire_at: datetime


class StatsInfo(BaseModel):
    schedules: ScheduleCounters
    runs: RunCounters
    upcoming: list[UpcomingRun]
