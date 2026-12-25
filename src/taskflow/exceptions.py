"""Taskflow exception hierarchy.

All exceptions raised by taskflow itself derive from :class:`TaskflowError`.
User task code may raise anything; user exceptions are captured, persisted and
re-raised to callers of ``TaskHandle.result()`` without being wrapped unless
they cannot be reconstructed across process boundaries (see
:class:`TaskExecutionError`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

__all__ = [
    "BackendError",
    "BackendUnavailableError",
    "BackpressureError",
    "ConfigurationError",
    "DeserializationError",
    "DuplicateTaskError",
    "InvalidTransitionError",
    "LeaseError",
    "LeaseExpiredError",
    "LeaseLostError",
    "MessageNotFoundError",
    "NotFoundError",
    "PayloadTooLargeError",
    "QueueError",
    "QueueFullError",
    "RateLimitExceededError",
    "RegistrationError",
    "ScheduleNotFoundError",
    "SerializationError",
    "StateError",
    "TaskCancelledError",
    "TaskExecutionError",
    "TaskNotFoundError",
    "TaskTimeoutError",
    "TaskflowError",
    "UnsupportedCapabilityError",
    "ValidationError",
    "ValidationErrors",
    "ValidationIssue",
    "WorkerNotFoundError",
]


_UNSET = object()


class TaskflowError(Exception):
    """Base class for every error raised by the taskflow framework.

    Every taskflow error can carry an optional ``hint`` (what to do next) and
    a ``context`` mapping (the offending field, value, backend, ...). Both are
    rendered by :meth:`__str__` and exposed structurally by :meth:`to_dict`,
    so callers can log rich diagnostics without parsing the message.

    Plain ``TaskflowError("message")`` keeps the exact old behaviour: no
    hint, no context and ``str(error) == "message"``.
    """

    def __init__(
        self,
        message: str = "",
        *args: Any,
        hint: str | None = None,
        context: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message, *args)
        self.message = message
        self.hint = hint
        self.context: dict[str, Any] = dict(context) if context else {}

    def with_hint(self, hint: str) -> TaskflowError:
        """Attach (or replace) the actionable hint and return ``self``."""
        self.hint = hint
        return self

    def with_context(self, **context: Any) -> TaskflowError:
        """Merge extra context keys and return ``self``."""
        self.context.update(context)
        return self

    def __str__(self) -> str:
        text = super().__str__()
        if self.context:
            rendered = ", ".join(f"{key}={value!r}" for key, value in self.context.items())
            text = f"{text}\n  context: {rendered}"
        if self.hint:
            text = f"{text}\n  hint: {self.hint}"
        return text

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-friendly view of the error (type, message, hint, context)."""
        data: dict[str, Any] = {"type": type(self).__name__, "message": self.message}
        if self.hint is not None:
            data["hint"] = self.hint
        if self.context:
            data["context"] = dict(self.context)
        return data


class ConfigurationError(TaskflowError):
    """Invalid or inconsistent configuration.

    Raised eagerly (preferably at construction time) when configuration values
    conflict or violate documented constraints.
    """


class ValidationError(TaskflowError):
    """A value failed validation (payload limits, name patterns, options)."""


@dataclass(frozen=True)
class ValidationIssue:
    """One problem found during validation, addressed by a dotted ``path``.

    ``path`` locates the offending setting (``SchedulerConfig.tick_interval``),
    ``message`` explains the constraint, ``hint`` says how to fix it and
    ``value`` keeps the rejected value when it is known.
    """

    path: str
    message: str
    hint: str | None = None
    value: Any = _UNSET

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"path": self.path, "message": self.message}
        if self.hint is not None:
            data["hint"] = self.hint
        if self.value is not _UNSET:
            data["value"] = self.value
        return data

    def __str__(self) -> str:
        text = f"{self.path}: {self.message}"
        if self.hint:
            text = f"{text}\n  hint: {self.hint}"
        return text


class ValidationErrors(ConfigurationError):
    """Several validation problems reported together instead of one at a time.

    Subclasses :class:`ConfigurationError`, so existing
    ``except ConfigurationError`` handlers keep working unchanged. The
    individual problems are available as :attr:`issues`.
    """

    def __init__(
        self,
        issues: Sequence[ValidationIssue],
        *,
        config: str | None = None,
    ) -> None:
        self.issues: tuple[ValidationIssue, ...] = tuple(issues)
        self.config = config
        count = len(self.issues)
        label = "issue" if count == 1 else "issues"
        message = f"{count} validation {label} found"
        if config:
            message = f"{message} in {config}"
        super().__init__(message)

    def __str__(self) -> str:
        lines = [self.message]
        for issue in self.issues:
            lines.append(f"  - {issue.path}: {issue.message}")
            if issue.hint:
                lines.append(f"    hint: {issue.hint}")
        return "\n".join(lines)

    def to_dict(self) -> dict[str, Any]:
        data = super().to_dict()
        data["issues"] = [issue.to_dict() for issue in self.issues]
        if self.config is not None:
            data["config"] = self.config
        return data


class RegistrationError(TaskflowError):
    """A task could not be registered."""


class DuplicateTaskError(RegistrationError):
    """A task with the same name is already registered.

    Pass ``on_duplicate="replace"`` to the registry if redefinition is
    intentional.
    """


class StateError(TaskflowError):
    """A lifecycle state operation is invalid."""


class InvalidTransitionError(StateError):
    """A state transition that is not allowed by the central state machine."""


class SerializationError(TaskflowError):
    """A value could not be serialized."""


class PayloadTooLargeError(SerializationError):
    """New work was refused: its arguments exceed ``payload_max_bytes``."""


class DeserializationError(SerializationError):
    """A payload could not be deserialized (bad data, disallowed type, ...)."""


class BackendError(TaskflowError):
    """A backend operation failed."""


class BackendUnavailableError(BackendError):
    """The backend service (Redis, PostgreSQL, ...) could not be reached."""


class UnsupportedCapabilityError(BackendError):
    """The configured backend does not support a requested feature.

    Taskflow validates configuration against declared backend capabilities and
    refuses to silently emulate unsupported behaviour.
    """


class QueueError(BackendError):
    """Queue transport failure."""


class QueueFullError(QueueError):
    """A capacity-limited queue rejected a new message (backpressure)."""


class MessageNotFoundError(QueueError):
    """A message id is unknown to the queue (already acked, expired or purged)."""


class NotFoundError(TaskflowError):
    """A referenced entity does not exist."""


class TaskNotFoundError(NotFoundError):
    """No invocation exists with the given id."""


class ScheduleNotFoundError(NotFoundError):
    """No schedule exists with the given id."""


class WorkerNotFoundError(NotFoundError):
    """No worker exists with the given id."""


class ExecutionError(TaskflowError):
    """Base class for failures produced while executing a task."""


class TaskExecutionError(ExecutionError):
    """Wraps an exception raised by user task code.

    When the original exception class cannot be reconstructed safely (for
    example across process boundaries), taskflow raises this generic wrapper
    carrying ``exc_type_name``, the message and the formatted traceback.
    """

    def __init__(
        self,
        message: str,
        *,
        exc_type_name: str = "Exception",
        traceback: str = "",
    ) -> None:
        super().__init__(message)
        self.exc_type_name = exc_type_name
        self.traceback = traceback


class TaskCancelledError(ExecutionError):
    """The task was cancelled before or during execution."""


class TaskTimeoutError(ExecutionError):
    """The task exceeded its execution deadline."""


class RetryExhaustedError(ExecutionError):
    """All retry attempts were consumed and the task finally failed."""

    def __init__(
        self,
        message: str,
        *,
        attempts: int,
        last_exception: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.attempts = attempts
        self.last_exception = last_exception


class LeaseError(ExecutionError):
    """Base class for ownership/lease failures."""


class LeaseExpiredError(LeaseError):
    """The lease holding a claimed task expired before completion."""


class LeaseLostError(LeaseError):
    """Ownership was lost: another owner holds the lease or the fence token is
    stale. Results written by the stale owner are rejected."""


class BackpressureError(TaskflowError):
    """A queue stayed at capacity beyond the allowed wait time."""


class RateLimitExceededError(TaskflowError):
    """A rate limit could not be satisfied within the allowed wait time."""
