"""Wire messages exchanged with queue backends."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

__all__ = [
    "ClaimedMessage",
    "Headers",
    "LeaseInfo",
    "QueueStats",
    "TaskMessage",
]


class Headers:
    """Well-known message header keys (transport metadata, never task args)."""

    CORRELATION_ID = "x-taskflow-correlation-id"
    TENANT = "x-taskflow-tenant"
    IDEMPOTENCY_KEY = "x-taskflow-idempotency-key"
    WORKFLOW_ID = "x-taskflow-workflow-id"
    PARENT_TASK_ID = "x-taskflow-parent-task-id"
    TRACEPARENT = "traceparent"
    TRACE_STATE = "tracestate"
    SCHEMA_VERSION = "x-taskflow-schema-version"
    # Poison-message tracking (PRD 8.5): last failure signature + run length.
    POISON_SIGNATURE = "x-taskflow-poison-signature"
    POISON_COUNT = "x-taskflow-poison-count"
    #: On an invocation: recorded as failed because its payload was too large.
    PAYLOAD_REFUSED = "x-taskflow-payload-refused"


@dataclass(slots=True)
class LeaseInfo:
    """A time-limited ownership claim over a claimed message.

    ``fence`` is a monotonically increasing number handed out on every claim
    of the same task. Backends that support fencing reject writes carrying an
    older fence than the current one, preventing stale workers from
    committing results after losing ownership.
    """

    token: str
    expires_at: datetime
    owner_id: str = ""
    fence: int = 0

    def expired(self, now: datetime) -> bool:
        return now >= self.expires_at


@dataclass(slots=True)
class TaskMessage:
    """Envelope placed on a queue backend."""

    id: str
    invocation_id: str
    task_name: str
    queue: str
    priority: int = 0
    attempt: int = 0
    payload: bytes = b""
    format: str = "json"
    headers: dict[str, str] = field(default_factory=dict)
    ready_at: datetime | None = None  # None -> immediately ready
    created_at: datetime | None = None
    delivery_count: int = 0


@dataclass(slots=True)
class ClaimedMessage:
    """A message together with the lease acquired by claiming it."""

    message: TaskMessage
    lease: LeaseInfo


@dataclass(slots=True)
class QueueStats:
    """Snapshot of queue state, as reported by ``QueueBackend.stats``."""

    name: str
    ready: int = 0
    delayed: int = 0
    in_flight: int = 0
    dead_letter: int = 0
    paused: bool = False
    capacity: int | None = None

    @property
    def depth(self) -> int:
        """Messages not yet acknowledged, as counted by ``QueueBackend.depths``."""
        return self.ready + self.delayed + self.in_flight
