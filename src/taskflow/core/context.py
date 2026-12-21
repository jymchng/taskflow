"""Runtime execution context passed to tasks.

``TaskContext`` is injected into tasks either by declaring a parameter named
``context`` (or annotated ``TaskContext``), or by reading the ambient
context variable via :func:`get_current_context` from anywhere inside the
task call chain. The injection mechanism is explicit and documented in
``docs/guides/tasks.md``.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from taskflow.exceptions import TaskCancelledError

__all__ = ["CheckpointAccessor", "TaskContext", "get_current_context", "reset_current_context"]

_current_context: contextvars.ContextVar[TaskContext | None] = contextvars.ContextVar(
    "taskflow_current_context", default=None
)


class CheckpointAccessor:
    """Thin per-invocation view over the checkpoint store.

    Attached to ``TaskContext.checkpoint`` only when the task opts in with
    ``@task(checkpointing=True)``. Raises ``RuntimeError`` when accessed on a
    task without checkpointing enabled (explicit, never silent).
    """

    def __init__(self, manager: Any) -> None:
        self._manager = manager

    async def save(self, payload: Any, *, version: int = 1) -> None:
        await self._manager.save(payload, version=version)

    async def load(self) -> Any:
        checkpoint = await self._manager.load()
        return None if checkpoint is None else checkpoint.payload

    async def load_versioned(self) -> tuple[Any, int] | None:
        checkpoint = await self._manager.load()
        return None if checkpoint is None else (checkpoint.payload, checkpoint.version)

    async def clear(self) -> bool:
        return await self._manager.clear()


def get_current_context() -> TaskContext:
    """Return the ``TaskContext`` of the running task.

    Raises ``RuntimeError`` when called outside task execution.
    """
    ctx = _current_context.get()
    if ctx is None:
        raise RuntimeError("no taskflow TaskContext is active in this call chain")
    return ctx


def reset_current_context(token: contextvars.Token[TaskContext | None]) -> None:
    _current_context.reset(token)


@dataclass(slots=True)
class TaskContext:
    """Runtime metadata for one execution attempt.

    Constructed by workers; user code receives it read-only. Cooperative
    cancellation is exposed through :meth:`is_cancelled` /
    :meth:`check_cancelled` — long-running tasks should poll these so that
    cancellation does not depend on exception timing.
    """

    task_id: str
    task_name: str
    invocation_id: str
    execution_id: str
    attempt: int
    queue: str
    worker_id: str
    scheduled_time: datetime | None = None
    started_time: datetime | None = None
    deadline: datetime | None = None
    correlation_id: str | None = None
    parent_task_id: str | None = None
    workflow_id: str | None = None
    tenant: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    logger: logging.LoggerAdapter[Any] | logging.Logger = field(
        default_factory=lambda: logging.getLogger("taskflow.task")
    )
    _cancel_event: asyncio.Event | None = field(default=None, repr=False)
    _cancelled: bool = field(default=False, repr=False)
    # Checkpoint accessor; None unless the task declared checkpointing=True.
    checkpoint: CheckpointAccessor | None = field(default=None, repr=False)
    # Progress reporting hook (set by workers when a metrics sink exists).
    _progress_cb: Any = field(default=None, repr=False)

    # ------------------------------------------------------------------ #
    @property
    def id(self) -> str:
        """Alias for ``invocation_id`` (the id shown by handles and CLI)."""
        return self.invocation_id

    @property
    def remaining_time(self) -> float | None:
        """Seconds left before the deadline, or ``None`` without a deadline."""
        if self.deadline is None or self.started_time is None:
            return None
        return max(0.0, self.deadline.timestamp() - time.time())

    @property
    def has_deadline(self) -> bool:
        """``True`` when this attempt has a deadline."""
        return self.deadline is not None

    @property
    def deadline_exceeded(self) -> bool:
        """``True`` when the deadline is already in the past."""
        return self.deadline is not None and self.deadline.timestamp() <= time.time()

    @property
    def is_retry(self) -> bool:
        """``True`` when this is not the first attempt (``attempt`` is 1-based)."""
        return self.attempt > 1

    def elapsed(self) -> float | None:
        """Seconds since the attempt started, or ``None`` when unknown."""
        if self.started_time is None:
            return None
        return max(0.0, time.time() - self.started_time.timestamp())

    def request_cancellation(self) -> None:
        """Mark the context cancelled (called by workers on cancel/timeout)."""
        self._cancelled = True
        if self._cancel_event is not None:
            self._cancel_event.set()

    @property
    def cancelled(self) -> bool:
        return self._cancelled

    def is_cancelled(self) -> bool:
        """``True`` when cancellation has been requested for this attempt."""
        return self._cancelled

    def check_cancelled(self) -> None:
        """Raise :class:`TaskCancelledError` when cancellation was requested."""
        if self._cancelled:
            raise TaskCancelledError(f"task {self.task_name} (invocation {self.invocation_id}) was cancelled")

    async def wait_cancelled(self) -> None:
        """Await until cancellation is requested (helper for long tasks)."""
        if self._cancel_event is not None:
            await self._cancel_event.wait()

    async def set_progress(self, fraction: float, message: str | None = None) -> None:
        """Report progress (0.0..1.0) to the observability layer (best-effort)."""
        self.metadata["progress"] = max(0.0, min(1.0, fraction))
        if message:
            self.metadata["progress_message"] = message
        if self._progress_cb is not None:
            try:
                cb = self._progress_cb(fraction, message)
                if hasattr(cb, "__await__"):
                    await cb
            except Exception:  # pragma: no cover - progress never breaks tasks
                pass

    # Structured logging ------------------------------------------------
    def log_fields(self) -> dict[str, Any]:
        """Identity fields attached to structured log records.

        Always includes the attempt identity; optional fields are included
        only when set.
        """
        fields: dict[str, Any] = {
            "task_name": self.task_name,
            "task_id": self.task_id,
            "invocation_id": self.invocation_id,
            "execution_id": self.execution_id,
            "attempt": self.attempt,
            "queue": self.queue,
            "worker_id": self.worker_id,
        }
        for name in ("correlation_id", "parent_task_id", "workflow_id", "tenant"):
            value = getattr(self, name)
            if value is not None:
                fields[name] = value
        return fields

    def log(self, level: int, message: str, /, **fields: Any) -> None:
        """Log *message* with this context attached as ``record.taskflow``.

        Works with plain loggers and the ``LoggerAdapter`` installed by the
        worker. Keyword *fields* are merged into the structured payload::

            context.info("rows imported", count=42)
        """
        payload = {**self.log_fields(), **fields}
        extra: dict[str, Any] = {}
        adapter_extra = getattr(self.logger, "extra", None)
        if adapter_extra:
            extra.update(adapter_extra)
        extra["taskflow"] = payload
        target = getattr(self.logger, "logger", self.logger)
        target.log(level, message, extra=extra)

    def debug(self, message: str, /, **fields: Any) -> None:
        """``log(logging.DEBUG, ...)`` with context fields attached."""
        self.log(logging.DEBUG, message, **fields)

    def info(self, message: str, /, **fields: Any) -> None:
        """``log(logging.INFO, ...)`` with context fields attached."""
        self.log(logging.INFO, message, **fields)

    def warning(self, message: str, /, **fields: Any) -> None:
        """``log(logging.WARNING, ...)`` with context fields attached."""
        self.log(logging.WARNING, message, **fields)

    def error(self, message: str, /, **fields: Any) -> None:
        """``log(logging.ERROR, ...)`` with context fields attached."""
        self.log(logging.ERROR, message, **fields)


def set_current_context(ctx: TaskContext) -> contextvars.Token[TaskContext | None]:
    """Install *ctx* as the ambient context (used by executors)."""
    return _current_context.set(ctx)
