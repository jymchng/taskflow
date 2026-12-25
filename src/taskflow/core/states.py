"""Central lifecycle state machines.

All state transitions in taskflow are validated against the transition tables
defined here. There is exactly one definition of what may follow what; both
the in-process worker and every persistence backend rely on it.

Task invocation lifecycle::

    PENDING --> SCHEDULED --> QUEUED --> CLAIMED --> RUNNING --> SUCCEEDED
                                    |           |--> RETRYING --> QUEUED
                                    |           |--> FAILED
                                    |           |--> TIMED_OUT
                                    |           |--> CANCELLED
                                    |           |--> QUEUED  (handed back / recovered)
                                    +--> CANCELLED

    FAILED / TIMED_OUT --> QUEUED      (manual retry only)

Worker lifecycle::

    INITIALIZING --> STARTING --> READY --> RUNNING --> DRAINING --> STOPPED
                                                          (failure: FAILED)
"""

from __future__ import annotations

from enum import Enum

from taskflow.exceptions import InvalidTransitionError

__all__ = [
    "ExecutionStatus",
    "ScheduleStatus",
    "TaskState",
    "WorkerState",
    "can_transition",
    "terminal_states",
    "validate_transition",
]


class TaskState(str, Enum):
    """States of a single task invocation."""

    PENDING = "pending"
    SCHEDULED = "scheduled"
    QUEUED = "queued"
    CLAIMED = "claimed"
    RUNNING = "running"
    RETRYING = "retrying"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"


class WorkerState(str, Enum):
    """States of a worker runtime."""

    INITIALIZING = "initializing"
    STARTING = "starting"
    READY = "ready"
    RUNNING = "running"
    DRAINING = "draining"
    STOPPED = "stopped"
    FAILED = "failed"


class ScheduleStatus(str, Enum):
    """States of a persisted schedule entity."""

    ACTIVE = "active"
    PAUSED = "paused"
    DISABLED = "disabled"
    COMPLETED = "completed"
    DELETED = "deleted"


class ExecutionStatus(str, Enum):
    """States of a single execution attempt record."""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    LOST = "lost"  # lease expired, outcome unknown
    ABANDONED = "abandoned"  # worker stopped while executing; requeued


# Allowed forward transitions for task invocations.
_TRANSITIONS: dict[TaskState, frozenset[TaskState]] = {
    TaskState.PENDING: frozenset({TaskState.SCHEDULED, TaskState.QUEUED, TaskState.CANCELLED}),
    TaskState.SCHEDULED: frozenset({TaskState.QUEUED, TaskState.CANCELLED}),
    # Queue-wait deadline expiry (PRD 5.3): an invocation that waited past its
    # deadline without starting is TIMED_OUT without executing.
    TaskState.QUEUED: frozenset({TaskState.CLAIMED, TaskState.CANCELLED, TaskState.TIMED_OUT}),
    TaskState.CLAIMED: frozenset(
        {
            TaskState.RUNNING,
            TaskState.QUEUED,  # released / recovered before execution
            TaskState.CANCELLED,
            TaskState.FAILED,  # failed at claim time (e.g. payload corrupt)
            TaskState.TIMED_OUT,  # queue-wait deadline expired at claim time
        }
    ),
    TaskState.RUNNING: frozenset(
        {
            TaskState.SUCCEEDED,
            TaskState.FAILED,
            TaskState.RETRYING,
            TaskState.TIMED_OUT,
            TaskState.CANCELLED,
            TaskState.QUEUED,  # handed back by a draining worker / recovered
        }
    ),
    TaskState.RETRYING: frozenset({TaskState.QUEUED, TaskState.CANCELLED, TaskState.FAILED}),
    # Manual retry paths.
    TaskState.FAILED: frozenset({TaskState.QUEUED}),
    TaskState.TIMED_OUT: frozenset({TaskState.QUEUED}),
    TaskState.SUCCEEDED: frozenset(),
    TaskState.CANCELLED: frozenset(),
}

_TERMINAL = frozenset({TaskState.SUCCEEDED, TaskState.CANCELLED})


def can_transition(current: TaskState, new: TaskState) -> bool:
    """Whether ``current -> new`` is allowed by the central state machine."""
    return new in _TRANSITIONS.get(current, frozenset())


def validate_transition(current: TaskState, new: TaskState) -> None:
    """Raise :class:`InvalidTransitionError` when the move is not allowed."""
    if not can_transition(current, new):
        raise InvalidTransitionError(f"cannot transition task from {current.value!r} to {new.value!r}")


def terminal_states() -> frozenset[TaskState]:
    """States from which a task invocation cannot move any further."""
    return _TERMINAL
