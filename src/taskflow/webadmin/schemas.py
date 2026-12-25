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

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

from taskflow._utils import QUEUE_NAME_PATTERN, to_utc, validate_queue_name

__all__ = [
    "CronTriggerIn",
    "EngineCounters",
    "ErrorResponse",
    "HealthInfo",
    "IntervalTriggerIn",
    "LastTickInfo",
    "NextRunsInfo",
    "OnceTriggerIn",
    "PageMeta",
    "RunInfo",
    "RunPage",
    "ScheduleCounters",
    "ScheduleCreate",
    "ScheduleInfo",
    "ScheduleNextRuns",
    "SchedulePage",
    "SchedulePatch",
    "ScheduleStats",
    "SchedulerInfo",
    "StatsInfo",
    "SubmissionCreate",
    "SubmissionInfo",
    "TaskInfo",
    "TickTiming",
    "TriggerIn",
    "UpcomingRun",
    "WorkerAdaptiveInfo",
    "WorkerPoolInfo",
    "WorkflowDetail",
    "WorkflowFanoutState",
    "WorkflowGraphEdge",
    "WorkflowGraphInfo",
    "WorkflowGraphNode",
    "WorkflowInfo",
    "WorkflowPage",
    "WorkflowStepState",
]

MisfirePolicy = Literal["skip", "fire_once", "fire_latest", "fire_all"]
OverlapPolicy = Literal["allow", "forbid", "replace", "queue", "coalesce"]

# Input bounds, taken from the tightest storage or runtime limit so a request
# is either valid on every backend or rejected with a 422.
#: SQL ``OFFSET`` is a signed 64-bit integer on SQLite and PostgreSQL.
MAX_OFFSET = 2**63 - 1
#: ``priority`` and ``max_runs`` are PostgreSQL ``INTEGER`` (32-bit) columns.
INT32_MIN, INT32_MAX = -(2**31), 2**31 - 1
#: ``datetime`` resolves microseconds; a shorter interval cannot advance it.
MIN_INTERVAL_SECONDS = 0.000001
#: ``now + duration`` must stay within ``datetime``'s year 9999. This is about
#: 7922 years, rounded down so the bound holds until 2077.
MAX_DURATION_SECONDS = 250_000_000_000

MaxRuns = Annotated[int, Field(gt=0, le=INT32_MAX)]
#: For requests only: responses must still show a bad name that is already stored.
QueueName = Annotated[
    str,
    AfterValidator(validate_queue_name),
    Field(json_schema_extra={"pattern": QUEUE_NAME_PATTERN.pattern}),
]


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
    seconds: float = Field(
        ge=MIN_INTERVAL_SECONDS,
        le=MAX_DURATION_SECONDS,
        description="Seconds between fires.",
    )
    fixed_rate: bool = Field(
        default=True,
        description="True keeps a fixed grid; false measures from the previous fire.",
    )


class OnceTriggerIn(_StrictModel):
    kind: Literal["once"]
    run_at: datetime = Field(
        description=(
            "ISO-8601 instant; naive values are treated as UTC. "
            "Must fall in the years 1 to 9999 once converted to UTC."
        )
    )

    @field_validator("run_at")
    @classmethod
    def _representable_in_utc(cls, value: datetime) -> datetime:
        try:
            to_utc(value)
        except OverflowError as exc:
            raise ValueError("must fall in the years 1 to 9999 in UTC") from exc
        return value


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
    queue: QueueName | None = None
    description: str | None = None
    max_runs: MaxRuns | None = None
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
    queue: QueueName | None = None
    description: str | None = None
    max_runs: MaxRuns | None = None
    misfire_policy: MisfirePolicy | None = None
    enabled: bool | None = None


class SubmissionCreate(_StrictModel):
    """One remote task submission.

    ``args``/``kwargs`` are validated against the registered task's signature
    before the invocation is queued; the remaining fields map onto the
    scheduler's dispatch options (``queue``, ``priority``, ``delay`` and
    ``idempotency_key``).
    """

    task_name: str = Field(min_length=1)
    args: list[Any] = Field(default_factory=list)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    queue: QueueName | None = None
    priority: int | None = Field(default=None, ge=INT32_MIN, le=INT32_MAX)
    delay: float | None = Field(default=None, ge=0, le=MAX_DURATION_SECONDS)
    idempotency_key: str | None = Field(default=None, min_length=1)

    @field_validator("task_name")
    @classmethod
    def _non_empty_task_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("task_name must not be empty")
        return value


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
    # Set when this process cannot read the stored task arguments.
    arguments_error: str | None = None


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
    # Set when this process cannot read the stored task arguments.
    arguments_error: str | None = None


class SchedulePage(BaseModel):
    """One page of schedules plus pagination metadata."""

    data: list[ScheduleInfo]
    meta: PageMeta


class RunPage(BaseModel):
    """One page of runs plus pagination metadata."""

    data: list[RunInfo]
    meta: PageMeta


# --------------------------------------------------------------------- #
# Workflows (read-only views over persisted execution documents)
# --------------------------------------------------------------------- #
class WorkflowInfo(BaseModel):
    """Summary of one workflow execution (from its persisted document)."""

    id: str
    name: str | None = None
    version: int | None = None
    status: str
    step_count: int
    steps_by_status: dict[str, int]


class WorkflowFanoutState(BaseModel):
    """One member of a map-over step's fan-out."""

    name: str
    status: str
    invocation_id: str | None = None


class WorkflowStepState(BaseModel):
    """Persisted state of one workflow step."""

    status: str
    invocation_id: str | None = None
    error: str | None = None
    compensation_status: str | None = None
    fanout: list[WorkflowFanoutState] = Field(default_factory=list)


class WorkflowDetail(WorkflowInfo):
    """A workflow summary plus its per-step state map."""

    steps: dict[str, WorkflowStepState]


class WorkflowPage(BaseModel):
    """One page of workflows plus pagination metadata."""

    data: list[WorkflowInfo]
    meta: PageMeta


class WorkflowGraphNode(BaseModel):
    """One node of the serializable workflow DAG."""

    name: str
    task: str | None = None
    status: str
    depends_on: list[str] = Field(default_factory=list)
    on_failure: str | None = None
    error: str | None = None
    compensation: str | None = None
    compensation_status: str | None = None
    wait_for_event: str | None = None
    fanout: list[WorkflowFanoutState] = Field(default_factory=list)


class WorkflowGraphEdge(BaseModel):
    """A dependency edge (``from`` -> ``to``) of the workflow DAG."""

    model_config = ConfigDict(populate_by_name=True)

    source: str = Field(alias="from")
    target: str = Field(alias="to")


class WorkflowGraphInfo(BaseModel):
    """Serializable DAG view of one workflow execution."""

    workflow_id: str
    name: str | None = None
    version: int | None = None
    status: str
    nodes: list[WorkflowGraphNode]
    edges: list[WorkflowGraphEdge]


class SubmissionInfo(BaseModel):
    """A submitted invocation as seen through the remote API.

    ``id`` is the submission identifier; it currently equals
    ``invocation_id`` because one submission maps one-to-one onto one task
    invocation (no extra table is needed). Both are returned so clients can
    depend on the submission vocabulary while the invocation id stays
    available for taskflow's own inspection commands.
    """

    id: str
    invocation_id: str
    task_name: str
    status: str
    queue: str
    priority: int
    submitted_at: datetime | None = None
    scheduled_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    attempts: int = 0
    result: Any | None = None
    error: str | None = None
    # Set when this process cannot read the stored task arguments.
    arguments_error: str | None = None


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


class WorkerAdaptiveInfo(BaseModel):
    """Adaptive concurrency controller state for one worker pool."""

    enabled: bool
    limit: int
    min_concurrency: int
    max_concurrency: int
    target_latency_ms: float
    p95_latency_ms: float | None = None
    samples: int
    increases: int
    decreases: int
    errors: int
    last_reason: str | None = None


class WorkerPoolInfo(BaseModel):
    """Live metrics of one worker pool (concurrency, counters, depth, p95)."""

    worker_id: str
    state: str
    queues: list[str]
    concurrency: int
    active: int
    claimed: int
    executed: int
    failed: int
    queue_depth: int
    queue_depths: dict[str, int]
    p95_latency_ms: float | None = None
    adaptive: WorkerAdaptiveInfo


class StatsInfo(BaseModel):
    schedules: ScheduleCounters
    runs: RunCounters
    upcoming: list[UpcomingRun]


class TickTiming(BaseModel):
    last_ms: float
    avg_ms: float
    max_ms: float


class EngineCounters(BaseModel):
    """Cumulative engine counters (mirrors ``SchedulerEngine.snapshot``)."""

    ticks: int
    ticks_failed: int
    due_schedules: int
    fires_dispatched: int
    schedules_processed: int
    late_fires: int
    misfires: int
    overlap_deferrals: int
    overlap_skips: int
    stale_revisions: int
    leases_recovered: int
    lost_workers_detected: int
    skipped_by_reason: dict[str, int]
    late_by_policy: dict[str, int]


class LastTickInfo(BaseModel):
    at: datetime | None = None
    duration_ms: float
    due: int
    dispatched: int
    skipped: int
    deferred: int
    stale: int


class SchedulerInfo(BaseModel):
    """Engine introspection plus the effective tuning knobs."""

    running: bool
    tick_interval: float
    dispatch_batch_size: int
    counters: EngineCounters | None = None
    tick_timing: TickTiming | None = None
    last_tick: LastTickInfo | None = None


class ScheduleNextRuns(BaseModel):
    schedule_id: str
    task_name: str
    status: str
    next_fire_at: datetime | None = None
    upcoming: list[datetime]


class NextRunsInfo(BaseModel):
    generated_at: datetime
    occurrences: int
    schedules: list[ScheduleNextRuns]
