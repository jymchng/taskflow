"""Persisted entity models."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from taskflow.core.states import ExecutionStatus, ScheduleStatus
from taskflow.core.unreadable import find_unreadable

__all__ = [
    "AuditRecord",
    "CheckpointRecord",
    "DeadLetterRecord",
    "EventRecord",
    "ExecutionClaim",
    "ExecutionRecord",
    "OutboxRecord",
    "QueuedInvocation",
    "ScheduleRecord",
    "WorkerRecord",
    "WorkflowRecord",
]


@dataclass(slots=True)
class ExecutionRecord:
    """One execution attempt of an invocation."""

    id: str
    invocation_id: str
    attempt: int
    status: ExecutionStatus = ExecutionStatus.RUNNING
    worker_id: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration: float | None = None
    result_ref: str | None = None
    error: str | None = None
    exc_type: str | None = None
    traceback: str | None = None
    # Fencing: incremented on every claim; result writes must match.
    fence: int = 0
    lease_expires_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ExecutionClaim:
    """Proof of ownership: the execution a worker started, and its fence.

    The claim holds while that execution is running. It ends when recovery
    marks the execution lost or another execution of the invocation starts.
    """

    execution_id: str
    fence: int


@dataclass(slots=True)
class ScheduleRecord:
    """A persisted schedule entity (first-class, survives restarts)."""

    id: str
    task_name: str
    trigger: dict[str, Any]  # {"type": "once"|"interval"|"cron"|"calendar"|"composite"|"event", ...params}
    timezone: str = "UTC"
    status: ScheduleStatus = ScheduleStatus.ACTIVE
    misfire_policy: str = "fire_once"
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    queue: str = "default"
    priority: int = 0
    max_runs: int | None = None
    start_at: datetime | None = None
    end_at: datetime | None = None
    next_run_at: datetime | None = None
    last_run_at: datetime | None = None
    run_count: int = 0
    created_at: datetime | None = None
    updated_at: datetime | None = None
    locked_by: str | None = None
    lease_expires_at: datetime | None = None
    correlation_id: str | None = None
    tags: tuple[str, ...] = ()
    description: str | None = None
    options: dict[str, Any] = field(default_factory=dict)
    # Monotonic revision: bumped on every mutation (update, pause, advance).
    # The engine validates the revision it claimed against the release; a
    # mismatch means the schedule changed under us and the stale advancement
    # is discarded (PRD 4.7 / SCH-005).
    revision: int = 0
    # How overlapping fires behave: allow | forbid | replace | queue | coalesce.
    overlap_policy: str = "allow"
    tenant: str | None = None

    @property
    def arguments_error(self) -> str | None:
        """Why this process cannot read the arguments, or ``None``.

        See :attr:`taskflow.core.invocation.TaskInvocation.arguments_error`.
        """
        return find_unreadable(self.args, self.kwargs)


@dataclass(slots=True)
class WorkerRecord:
    """A worker instance known to the system."""

    id: str
    hostname: str
    pid: int
    status: str = "starting"
    concurrency: int = 1
    queues: tuple[str, ...] = ()
    version: str = ""
    started_at: datetime | None = None
    last_heartbeat: datetime | None = None
    capabilities: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class DeadLetterRecord:
    """A task that exhausted its retries (dead-letter persistence)."""

    id: str
    invocation_id: str
    task_name: str
    queue: str
    error: str
    exc_type: str
    attempts: int
    created_at: datetime | None = None
    payload_ref: str | None = None
    resolved: bool = False
    resolved_at: datetime | None = None
    # Failure classification: exhausted | poison | cancelled | unknown.
    classification: str = "exhausted"
    # Whether the message payload/args snapshot is retained for inspection.
    args_json: str | None = None
    kwargs_json: str | None = None
    # Archived letters are kept for audit/export but excluded from active lists.
    archived: bool = False
    archived_at: datetime | None = None
    tenant: str | None = None


@dataclass(frozen=True, slots=True)
class QueuedInvocation:
    """What finding lost messages needs to know of a ``QUEUED`` invocation."""

    id: str
    task_name: str
    queue: str
    attempts: int = 0
    created_at: datetime | None = None


@dataclass(slots=True)
class OutboxRecord:
    """Dispatch intent row written atomically with an invocation record.

    Enables the transactional outbox pattern (PRD 31.5) on backends with a
    real transaction boundary: the invocation record and the dispatch intent
    commit together; the dispatcher later relays them to the queue.
    """

    id: str
    invocation_id: str
    message_json: str  # serialized TaskMessage (transport-neutral)
    created_at: datetime | None = None
    sent_at: datetime | None = None
    # Lease-based claiming for the dispatcher (REL-004): a dispatcher claims a
    # batch with a lease; expired claims are recoverable by any dispatcher.
    claimed_by: str | None = None
    lease_expires_at: datetime | None = None
    attempts: int = 0
    last_error: str | None = None


@dataclass(slots=True)
class WorkflowRecord:
    """Coordination state of a workflow execution (JSON document)."""

    id: str
    definition: dict[str, Any]
    state: dict[str, Any]
    status: str = "running"
    created_at: datetime | None = None
    updated_at: datetime | None = None
    revision: int = 0


@dataclass(slots=True)
class AuditRecord:
    """Append-only audit entry for administrative/manual interventions."""

    id: str
    at: datetime | None = None
    actor: str = "system"
    action: str = ""
    target_type: str = ""
    target_id: str = ""
    details: dict[str, Any] = field(default_factory=dict)
    tenant: str | None = None


@dataclass(slots=True)
class CheckpointRecord:
    """A resumable progress checkpoint for one invocation (PRD 5.5)."""

    invocation_id: str
    task_name: str
    version: int = 1  # payload schema version, bumped by task authors
    payload_json: str = "{}"
    updated_at: datetime | None = None


@dataclass(slots=True)
class EventRecord:
    """A persisted application event (replayable event log, PRD 7)."""

    id: str
    event_type: str
    payload_json: str = "{}"
    attributes_json: str = "{}"
    occurred_at: datetime | None = None
    source: str = "application"
    tenant: str | None = None
    version: int = 1
    correlation_id: str | None = None
    # Dead-lettered events: final delivery to some handler failed; retained
    # for inspection and replay (EVT-006).
    dead_letter: bool = False
    delivery_error: str | None = None
