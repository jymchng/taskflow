"""Framework-wide event notifications.

Events are *best-effort* notifications, distinct from middleware hooks
(critical, in-path). A slow or failing event handler never changes task
lifecycle outcomes; delivery failures are logged.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from taskflow._utils import utcnow

__all__ = [
    "BackendDisconnected",
    "BackendReconnected",
    "Event",
    "ScheduleDeleted",
    "ScheduleFired",
    "SchedulePaused",
    "ScheduleResumed",
    "TaskCancelled",
    "TaskClaimed",
    "TaskDeadLettered",
    "TaskEnqueued",
    "TaskFailed",
    "TaskRegistered",
    "TaskRetried",
    "TaskScheduled",
    "TaskSoftTimedOut",
    "TaskStarted",
    "TaskSucceeded",
    "TaskTimedOut",
    "WorkerLost",
    "WorkerStarted",
    "WorkerStopped",
]


@dataclass(frozen=True, slots=True)
class Event:
    """Base class for all events."""

    timestamp: datetime = field(default_factory=utcnow, init=False)

    @property
    def name(self) -> str:
        return type(self).__name__


@dataclass(frozen=True, slots=True)
class TaskRegistered(Event):
    task_name: str = ""


@dataclass(frozen=True, slots=True)
class TaskEnqueued(Event):
    invocation_id: str = ""
    task_name: str = ""
    queue: str = ""
    delay: float | None = None
    idempotency_key: str | None = None


@dataclass(frozen=True, slots=True)
class TaskScheduled(Event):
    """A one-shot scheduled execution was persisted (schedule_once/enqueue_at)."""

    invocation_id: str = ""
    schedule_id: str | None = None
    task_name: str = ""
    run_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class TaskClaimed(Event):
    invocation_id: str = ""
    task_name: str = ""
    worker_id: str = ""
    queue: str = ""


@dataclass(frozen=True, slots=True)
class TaskStarted(Event):
    invocation_id: str = ""
    task_name: str = ""
    worker_id: str = ""
    attempt: int = 0


@dataclass(frozen=True, slots=True)
class TaskSucceeded(Event):
    invocation_id: str = ""
    task_name: str = ""
    worker_id: str | None = None
    duration: float | None = None
    attempt: int = 0


@dataclass(frozen=True, slots=True)
class TaskFailed(Event):
    invocation_id: str = ""
    task_name: str = ""
    error: str = ""
    exc_type: str = ""
    attempts: int = 0
    worker_id: str | None = None


@dataclass(frozen=True, slots=True)
class TaskRetried(Event):
    invocation_id: str = ""
    task_name: str = ""
    attempt: int = 0
    delay: float = 0.0
    error: str = ""


@dataclass(frozen=True, slots=True)
class TaskCancelled(Event):
    invocation_id: str = ""
    task_name: str = ""


@dataclass(frozen=True, slots=True)
class TaskTimedOut(Event):
    invocation_id: str = ""
    task_name: str = ""
    timeout: float | None = None
    worker_id: str | None = None


@dataclass(frozen=True, slots=True)
class TaskSoftTimedOut(Event):
    """Warning-only soft-timeout signal (no cancellation is issued)."""

    invocation_id: str = ""
    task_name: str = ""
    soft_timeout: float = 0.0
    worker_id: str | None = None


@dataclass(frozen=True, slots=True)
class TaskDeadLettered(Event):
    invocation_id: str = ""
    task_name: str = ""
    error: str = ""
    attempts: int = 0


@dataclass(frozen=True, slots=True)
class WorkerStarted(Event):
    worker_id: str = ""
    queues: tuple[str, ...] = ()
    concurrency: int = 0


@dataclass(frozen=True, slots=True)
class WorkerStopped(Event):
    worker_id: str = ""


@dataclass(frozen=True, slots=True)
class WorkerLost(Event):
    worker_id: str = ""
    last_heartbeat: datetime | None = None


@dataclass(frozen=True, slots=True)
class ScheduleFired(Event):
    schedule_id: str = ""
    task_name: str = ""
    fire_time: datetime | None = None
    invocation_id: str = ""


@dataclass(frozen=True, slots=True)
class SchedulePaused(Event):
    schedule_id: str = ""


@dataclass(frozen=True, slots=True)
class ScheduleResumed(Event):
    schedule_id: str = ""


@dataclass(frozen=True, slots=True)
class ScheduleDeleted(Event):
    schedule_id: str = ""


@dataclass(frozen=True, slots=True)
class BackendDisconnected(Event):
    backend: str = ""
    detail: str = ""


@dataclass(frozen=True, slots=True)
class BackendReconnected(Event):
    backend: str = ""
    detail: str = ""
