"""Task definitions and the callable-kind classification rules.

A :class:`TaskDefinition` is the single registration-time artifact describing
*how* a unit of business logic behaves: its name, queue, retry policy,
timeouts, limits and metadata. It never contains infrastructure references,
which is what keeps application code backend-agnostic.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Literal

from taskflow._utils import validate_task_name
from taskflow.exceptions import RegistrationError

__all__ = [
    "CallableKind",
    "CircuitBreakerSpec",
    "RateLimitSpec",
    "TaskDefinition",
    "classify_callable",
]

ExecutionMode = Literal["auto", "async", "thread", "process"]


class CallableKind(Enum):
    """Deterministic classification of a task callable.

    Taskflow does not rely exclusively on ``inspect.iscoroutinefunction``:
    callable objects and ``functools.partial`` wrappers require unwrapping.
    See ``classify_callable`` and the unit tests covering every kind.
    """

    ASYNC_FUNCTION = "async_function"
    SYNC_FUNCTION = "sync_function"
    ASYNC_CALLABLE_OBJECT = "async_callable_object"
    SYNC_CALLABLE_OBJECT = "sync_callable_object"


def classify_callable(fn: Callable[..., Any]) -> CallableKind:
    """Classify *fn* deterministically.

    Unwraps ``functools.partial`` and inspects callable-object ``__call__``
    methods in addition to plain functions and methods.
    """
    target: Any = fn
    if isinstance(target, functools.partial):
        target = target.func
    if inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target):
        raise RegistrationError(
            f"task callable {fn!r} is a generator function; tasks must return a value, not a generator"
        )
    if inspect.iscoroutinefunction(target):
        return CallableKind.ASYNC_FUNCTION
    call = getattr(target, "__call__", None)  # noqa: B004 - bound method needed for inspection
    if call is not None and inspect.iscoroutinefunction(call):
        return CallableKind.ASYNC_CALLABLE_OBJECT
    if inspect.isfunction(target) or inspect.ismethod(target):
        return CallableKind.SYNC_FUNCTION
    return CallableKind.SYNC_CALLABLE_OBJECT


@dataclass(slots=True)
class RateLimitSpec:
    """Declarative rate limit attached to a task definition.

    ``key`` defaults to the task name; custom grouping keys (tenant, queue,
    arbitrary strings) are supported by the limits subsystem.
    """

    limit: int
    window: float
    algorithm: Literal["fixed_window", "sliding_window", "token_bucket"] = "fixed_window"
    key: str | None = None
    burst: int | None = None  # token bucket capacity; defaults to ``limit``

    def __post_init__(self) -> None:
        if self.limit <= 0:
            raise ValueError("rate limit must be positive")
        if self.window <= 0:
            raise ValueError("rate limit window must be positive")
        if self.burst is not None and self.burst < self.limit:
            raise ValueError("token bucket burst cannot be smaller than limit")


@dataclass(frozen=True, slots=True)
class CircuitBreakerSpec:
    """Declarative circuit breaker attached to a task (PRD 8.3).

    The breaker is process-local (documented); failures are counted per
    breaker ``name`` across every attempt of tasks that declare it.
    """

    name: str
    failure_threshold: int = 5
    recovery_timeout: float = 30.0
    success_threshold: int = 2

    def __post_init__(self) -> None:
        if self.failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if self.recovery_timeout <= 0:
            raise ValueError("recovery_timeout must be positive")
        if self.success_threshold < 1:
            raise ValueError("success_threshold must be >= 1")


@dataclass(eq=False, slots=True)
class TaskDefinition:
    """Registration metadata plus the executable callable for one task."""

    func: Callable[..., Any]
    name: str
    queue: str | None = None
    priority: int = 0
    timeout: float | None = None
    # Extra time granted after ``timeout`` before the attempt is abandoned
    # (cooperative cancellation window). See docs/architecture/guarantees.md.
    grace_period: float = 5.0
    execution_mode: ExecutionMode = "auto"
    # Retry configuration (translated to retry.RetryPolicy at execution time).
    retries: int = 0
    retry_backoff: Literal["fixed", "linear", "exponential"] = "exponential"
    retry_initial_delay: float = 1.0
    retry_max_delay: float = 300.0
    retry_jitter: bool = True
    retry_on: tuple[type[BaseException], ...] = ()
    non_retryable_on: tuple[type[BaseException], ...] = ()
    retry_predicate: Callable[[BaseException, int], bool] | None = None
    # Execution control.
    max_concurrency: int | None = None
    rate_limit: RateLimitSpec | None = None
    idempotency_ttl: float | None = None
    # Advanced execution (PRD 5):
    # Named execution environment resolved against worker capabilities
    # ("gpu", "cpu_intensive", "high_memory", ...). Workers advertise the
    # profiles they can serve; unmatched tasks are not claimed.
    execution_profile: str | None = None
    # Arbitrary resource requirements matched against worker capacity.
    resources: dict[str, float] = field(default_factory=dict)
    # Maximum seconds allowed in queue before the invocation is marked
    # TIMED_OUT without executing (queue-wait deadline, PRD 5.3).
    queue_wait_timeout: float | None = None
    # Warning-only timeout: logged + emitted as an event, no cancellation.
    soft_timeout: float | None = None
    # Opt-in checkpointing: context.checkpoint persists progress through the
    # persistence backend so retries/resume continue where the task left off.
    checkpointing: bool = False
    # Circuit breaker configuration (PRD 8.3); None disables.
    circuit_breaker: CircuitBreakerSpec | None = None
    # Poison-message detection: stop retrying after N consecutive identical
    # deterministic failures. None inherits the configured default.
    poison_threshold: int | None = None
    # Optional custom failure signature (exception -> str) used for poison
    # detection. None inherits the scheduler default or the built-in
    # exception-type + normalized-message signature.
    poison_signature: Callable[[BaseException], str] | None = None
    # Argument names to redact in logs/inspection (payload security).
    sensitive_args: tuple[str, ...] = ()
    # Serialization and results.
    serializer: str = "json"
    result_retention: float | None = None
    # Decorators / observability / classification.
    middlewares: tuple[Any, ...] = ()
    tags: tuple[str, ...] = ()
    description: str | None = None
    version: str = "1"
    tenant: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    kind: CallableKind = field(init=False)

    def __post_init__(self) -> None:
        self.kind = classify_callable(self.func)
        try:
            validate_task_name(self.name)
        except ValueError as exc:
            raise RegistrationError(str(exc)) from exc
        if self.retries < 0:
            raise RegistrationError(f"task {self.name!r}: retries cannot be negative")
        if self.timeout is not None and self.timeout <= 0:
            raise RegistrationError(f"task {self.name!r}: timeout must be positive")
        if self.poison_signature is not None and not callable(self.poison_signature):
            raise RegistrationError(
                f"task {self.name!r}: poison_signature must be callable or None"
            )

    # ------------------------------------------------------------------ #
    @property
    def is_async(self) -> bool:
        return self.kind in (CallableKind.ASYNC_FUNCTION, CallableKind.ASYNC_CALLABLE_OBJECT)

    @property
    def module(self) -> str:
        return getattr(self.func, "__module__", "") or ""

    @property
    def qualname(self) -> str:
        return getattr(self.func, "__qualname__", getattr(self.func, "__name__", "")) or ""

    def effective_name(self, given: str | None = None) -> str:
        return given or self.name

    def manifest(self) -> dict[str, Any]:
        """Serializable description of the definition (function excluded).

        Used for inspection APIs and persistence of registration metadata.
        """
        rate = None
        if self.rate_limit is not None:
            rate = {
                "limit": self.rate_limit.limit,
                "window": self.rate_limit.window,
                "algorithm": self.rate_limit.algorithm,
                "key": self.rate_limit.key,
                "burst": self.rate_limit.burst,
            }
        return {
            "name": self.name,
            "queue": self.queue,
            "priority": self.priority,
            "timeout": self.timeout,
            "grace_period": self.grace_period,
            "execution_mode": self.execution_mode,
            "retries": self.retries,
            "retry_backoff": self.retry_backoff,
            "retry_initial_delay": self.retry_initial_delay,
            "retry_max_delay": self.retry_max_delay,
            "retry_jitter": self.retry_jitter,
            "retry_on": [e.__name__ for e in self.retry_on],
            "non_retryable_on": [e.__name__ for e in self.non_retryable_on],
            "max_concurrency": self.max_concurrency,
            "rate_limit": rate,
            "execution_profile": self.execution_profile,
            "resources": dict(self.resources),
            "queue_wait_timeout": self.queue_wait_timeout,
            "soft_timeout": self.soft_timeout,
            "checkpointing": self.checkpointing,
            "circuit_breaker": (
                {
                    "name": self.circuit_breaker.name,
                    "failure_threshold": self.circuit_breaker.failure_threshold,
                    "recovery_timeout": self.circuit_breaker.recovery_timeout,
                    "success_threshold": self.circuit_breaker.success_threshold,
                }
                if self.circuit_breaker is not None
                else None
            ),
            "poison_threshold": self.poison_threshold,
            "sensitive_args": list(self.sensitive_args),
            "serializer": self.serializer,
            "result_retention": self.result_retention,
            "tags": list(self.tags),
            "description": self.description,
            "version": self.version,
            "tenant": self.tenant,
            "metadata": self.metadata,
            "kind": self.kind.value,
            "module": self.module,
            "qualname": self.qualname,
        }

    def build_invocation_args(
        self, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[tuple[Any, ...], dict[str, Any]]:
        """Split user args from an injected ``TaskContext`` parameter.

        Dependency injection is explicit: if the callable declares a parameter
        annotated as ``TaskContext`` (by name ``context`` or by annotation),
        the runtime context is passed there; user kwargs must not collide.
        """

        sig_ok = self._wants_context()
        if sig_ok and "context" in kwargs:
            raise RegistrationError(
                f"task {self.name!r}: 'context' is injected automatically; do not pass it manually"
            )
        return args, kwargs

    def _wants_context(self) -> bool:
        try:
            hints = inspect.signature(self.func).parameters
        except (TypeError, ValueError):
            return False
        return any(_is_context(param) for param in hints.values())

    def positional_names(self, count: int) -> list[str | None]:
        """The parameter each of *count* positional arguments belongs to.

        The injected context is left out, since callers never pass it. ``None``
        stands for an argument without a known parameter: one too many, any if
        the signature is unavailable, and those in ``*args`` when a name in
        ``sensitive_args`` is not a parameter, because it may be meant for them.
        """
        try:
            parameters = inspect.signature(self.func).parameters.values()
        except (TypeError, ValueError):
            return [None] * count
        names: list[str | None] = [
            p.name
            for p in parameters
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD) and not _is_context(p)
        ]
        rest = next((p.name for p in parameters if p.kind is p.VAR_POSITIONAL), None)
        if not {n.lower() for n in self.sensitive_args} <= {p.name.lower() for p in parameters}:
            rest = None
        return (names + [rest] * count)[:count]


def _is_context(param: inspect.Parameter) -> bool:
    """Whether the runtime injects its ``TaskContext`` for *param*."""
    ann = param.annotation
    if param.name == "context":
        return True
    if ann is inspect.Parameter.empty:
        return False
    return "TaskContext" in (ann if isinstance(ann, str) else getattr(ann, "__name__", str(ann)))


CoroutineLike = Coroutine[Any, Any, Any]
