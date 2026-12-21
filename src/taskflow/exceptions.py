"""Taskflow exception hierarchy.

All exceptions raised by taskflow itself derive from :class:`TaskflowError`.
User task code may raise anything; user exceptions are captured, persisted and
re-raised to callers of ``TaskHandle.result()`` without being wrapped unless
they cannot be reconstructed across process boundaries (see
:class:`TaskExecutionError`).
"""

from __future__ import annotations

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
    "WorkerNotFoundError",
]


class TaskflowError(Exception):
    """Base class for every error raised by the taskflow framework."""


class ConfigurationError(TaskflowError):
    """Invalid or inconsistent configuration.

    Raised eagerly (preferably at construction time) when configuration values
    conflict or violate documented constraints.
    """


class ValidationError(TaskflowError):
    """A value failed validation (payload limits, name patterns, options)."""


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
