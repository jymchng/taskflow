"""Framework-wide event notifications.

Events are *best-effort* notifications, distinct from middleware hooks
(critical, in-path). A slow or failing event handler never changes task
lifecycle outcomes; delivery failures are logged.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, ClassVar

from taskflow._utils import utcnow

__all__ = [
    "ApplicationEventEmitted",
    "BackendDisconnected",
    "BackendReconnected",
    "Event",
    "ScheduleDeleted",
    "ScheduleFired",
    "SchedulePaused",
    "ScheduleResumed",
    "SchedulerStarted",
    "SchedulerStopped",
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
    "WorkflowStepCancelled",
    "WorkflowStepFailed",
    "WorkflowStepSkipped",
    "WorkflowStepStarted",
    "WorkflowStepSucceeded",
]

#: Insert a separator before each interior capital: ``TaskSucceeded`` ->
#: ``task.succeeded``, ``WorkflowStepStarted`` -> ``workflow.step.started``.
_TOPIC_BOUNDARY = re.compile(r"(?<!^)(?=[A-Z])")


@dataclass(frozen=True, slots=True)
class Event:
    """Base class for all events.

    Every event has a stable dotted ``topic`` (derived from its class name, or
    from ``event_topic`` when a class needs to override it) used by wildcard
    subscriptions such as ``"task.*"``.
    """

    timestamp: datetime = field(default_factory=utcnow, init=False)
    event_topic: ClassVar[str | None] = None

    @property
    def name(self) -> str:
        return type(self).__name__

    @property
    def topic(self) -> str:
        explicit = type(self).event_topic
        if explicit:
            return explicit
        return _TOPIC_BOUNDARY.sub(".", type(self).__name__).lower()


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


# --------------------------------------------------------------------------- #
# Scheduler lifecycle
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class SchedulerStarted(Event):
    """The scheduler finished starting (engine and optional worker are up)."""

    scheduler_id: str = ""


@dataclass(frozen=True, slots=True)
class SchedulerStopped(Event):
    """The scheduler is shutting down; backends are still open when emitted."""

    scheduler_id: str = ""


# --------------------------------------------------------------------------- #
# Workflow step lifecycle
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class WorkflowStepStarted(Event):
    workflow_id: str = ""
    step_name: str = ""
    task_name: str = ""
    invocation_id: str = ""


@dataclass(frozen=True, slots=True)
class WorkflowStepSucceeded(Event):
    workflow_id: str = ""
    step_name: str = ""
    invocation_id: str | None = None


@dataclass(frozen=True, slots=True)
class WorkflowStepFailed(Event):
    workflow_id: str = ""
    step_name: str = ""
    invocation_id: str | None = None
    error: str = ""


@dataclass(frozen=True, slots=True)
class WorkflowStepSkipped(Event):
    workflow_id: str = ""
    step_name: str = ""


@dataclass(frozen=True, slots=True)
class WorkflowStepCancelled(Event):
    workflow_id: str = ""
    step_name: str = ""


# --------------------------------------------------------------------------- #
# Bridge from the durable application-event log
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class ApplicationEventEmitted(Event):
    """In-process notification for an application event.

    This mirrors an event that was also persisted in the durable application
    event log; it is a *notification*, not a second copy of the log. Use
    :class:`taskflow.ApplicationEventEngine` for history, replay and delivery
    guarantees.
    """

    event_type: str = ""
    event_id: str = ""
    payload: Mapping[str, Any] = field(default_factory=dict)
    tenant: str | None = None
    correlation_id: str | None = None
