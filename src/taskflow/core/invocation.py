"""Task invocation: a concrete request to execute a task."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from taskflow.core.states import TaskState, can_transition, validate_transition
from taskflow.core.unreadable import find_unreadable

__all__ = ["TaskInvocation"]


@dataclass(slots=True)
class TaskInvocation:
    """One request to execute a task, persisted as a first-class record.

    A task definition describes *how* to run; an invocation is *a particular
    run request* with its own identity, arguments, status and history.
    """

    id: str
    task_name: str
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    queue: str = "default"
    priority: int = 0
    status: TaskState = TaskState.PENDING
    created_at: datetime | None = None
    scheduled_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    attempts: int = 0
    max_attempts: int = 1
    timeout: float | None = None
    worker_id: str | None = None
    correlation_id: str | None = None
    idempotency_key: str | None = None
    tenant: str | None = None
    tags: tuple[str, ...] = ()
    headers: dict[str, str] = field(default_factory=dict)
    workflow_id: str | None = None
    parent_task_id: str | None = None
    schedule_id: str | None = None
    scheduled_fire_time: datetime | None = None
    next_retry_at: datetime | None = None
    last_error: str | None = None
    result_id: str | None = None
    updated_at: datetime | None = None

    @property
    def arguments_error(self) -> str | None:
        """Why this process cannot read the arguments, or ``None``.

        Set when an argument's class cannot be imported here, for example. The
        affected values are then :class:`~taskflow.core.unreadable.UnreadableValue`.
        """
        return find_unreadable(self.args, self.kwargs)

    def copy_with(self, **changes: Any) -> TaskInvocation:
        """Return a copy with ``changes`` applied (record updates are immutable-friendly)."""
        return replace(self, **changes)

    def transition_to(self, new_state: TaskState) -> TaskInvocation:
        """Validate and apply a state transition, returning an updated copy."""
        validate_transition(self.status, new_state)
        return self.copy_with(status=new_state, updated_at=datetime.now(tz=self._tz()))

    def can_transition_to(self, new_state: TaskState) -> bool:
        return can_transition(self.status, new_state)

    def is_terminal(self) -> bool:
        return self.status in (TaskState.SUCCEEDED, TaskState.CANCELLED)

    @staticmethod
    def _tz() -> Any:  # pragma: no cover - trivial
        from datetime import UTC

        return UTC
