"""Taskflow decorators — factories, always invoked with parentheses.

This is a permanent API convention (PRD 4): every decorator in taskflow is a
*decorator factory* and MUST be called, even without arguments::

    @task()                      # correct
    async def send_email(...): ...

    @task                        # WRONG — prohibited, raises TypeError
    async def send_email(...): ...

The prohibition is enforced structurally: every decorator below accepts
**keyword-only** arguments, so bare application (``@task`` passing the
function as a positional argument) raises ``TypeError`` immediately. There is
no dual-mode detection, no callable sniffing, no overload handling —
by design, and enforced by dedicated tests.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any, TypeVar

from taskflow.core.task import RateLimitSpec, TaskDefinition
from taskflow.scheduler.schedules import ScheduleSpec

__all__ = ["middleware", "on_event", "schedule", "task", "worker"]

T = TypeVar("T")


def _reject_bare_usage() -> None:
    """Shared error for bare decorator application.

    Called when a decorator receives a positional callable argument, which
    can only happen through prohibited bare syntax (``@task`` instead of
    ``@task()``).
    """
    raise TypeError(
        "taskflow decorators must be invoked with parentheses, e.g. @task() — "
        "bare usage like @task is not supported"
    )


# --------------------------------------------------------------------------- #
# @task(...)
# --------------------------------------------------------------------------- #
def task(
    *,
    name: str | None = None,
    queue: str | None = None,
    retries: int | None = None,
    timeout: float | None = None,
    priority: int = 0,
    grace_period: float = 5.0,
    execution_mode: str = "auto",
    max_concurrency: int | None = None,
    rate_limit: RateLimitSpec | None = None,
    serializer: str = "json",
    result_retention: float | None = None,
    middlewares: Sequence[Any] = (),
    tags: Sequence[str] = (),
    description: str | None = None,
    version: str = "1",
    tenant: str | None = None,
    retry_backoff: str = "exponential",
    retry_initial_delay: float = 1.0,
    retry_max_delay: float = 300.0,
    retry_jitter: bool = True,
    retry_on: tuple[type[BaseException], ...] = (),
    non_retryable_on: tuple[type[BaseException], ...] = (),
    retry_predicate: Callable[[BaseException, int], bool] | None = None,
    idempotency_ttl: float | None = None,
    # Advanced execution (PRD 5):
    execution_profile: str | None = None,
    resources: Mapping[str, float] | None = None,
    queue_wait_timeout: float | None = None,
    soft_timeout: float | None = None,
    checkpointing: bool = False,
    circuit_breaker: Any | None = None,
    poison_threshold: int | None = None,
    poison_signature: Callable[[BaseException], str] | None = None,
    sensitive_args: Sequence[str] = (),
    **metadata: Any,
) -> Callable[[T], T]:
    """Register a callable as a taskflow task.

    Example::

        @task(
            name="notifications.send_email",
            queue="notifications",
            retries=3,
            timeout=60,
        )
        async def send_email(user_id: int, template: str) -> dict:
            return {"sent": True}

    The decorator returns the original function unchanged (identity and
    metadata preserved) and attaches a ``TaskDefinition`` under
    ``__taskflow_definition__`` for :meth:`Scheduler.register` to pick up.
    """
    if retries is not None and retries < 0:
        raise ValueError("retries cannot be negative")
    if poison_signature is not None and not callable(poison_signature):
        raise TypeError("poison_signature must be callable or None")

    def decorator(target: T) -> T:
        if not callable(target):
            _reject_bare_usage()
        resolved_name = name or f"{getattr(target, '__module__', 'app')}.{getattr(target, '__qualname__', getattr(target, '__name__', repr(target)))}"
        definition = TaskDefinition(
            func=target,  # type: ignore[arg-type]
            name=resolved_name,
            queue=queue,
            priority=priority,
            timeout=timeout,
            grace_period=grace_period,
            execution_mode=execution_mode,  # type: ignore[arg-type]
            retries=retries if retries is not None else 0,
            retry_backoff=retry_backoff,  # type: ignore[arg-type]
            retry_initial_delay=retry_initial_delay,
            retry_max_delay=retry_max_delay,
            retry_jitter=retry_jitter,
            retry_on=retry_on,
            non_retryable_on=non_retryable_on,
            retry_predicate=retry_predicate,
            max_concurrency=max_concurrency,
            rate_limit=rate_limit,
            idempotency_ttl=idempotency_ttl,
            execution_profile=execution_profile,
            resources=dict(resources or {}),
            queue_wait_timeout=queue_wait_timeout,
            soft_timeout=soft_timeout,
            checkpointing=checkpointing,
            circuit_breaker=circuit_breaker,
            poison_threshold=poison_threshold,
            poison_signature=poison_signature,
            sensitive_args=tuple(sensitive_args),
            serializer=serializer,
            result_retention=result_retention,
            middlewares=tuple(middlewares),
            tags=tuple(tags),
            description=description,
            version=version,
            tenant=tenant,
            metadata=dict(metadata),
        )
        target.__taskflow_definition__ = definition  # type: ignore[attr-defined]
        return target

    return decorator


# --------------------------------------------------------------------------- #
# @schedule(...)
# --------------------------------------------------------------------------- #
def schedule(
    *,
    cron: str | None = None,
    every: float | None = None,
    fixed_rate: bool = True,
    at: datetime | None = None,
    calendar_rule: Any | None = None,
    composite: Any | None = None,
    on_event: str | None = None,
    jitter: float | None = None,
    align_to: int | None = None,
    timezone: str | None = None,
    queue: str | None = None,
    priority: int = 0,
    misfire_policy: str = "fire_once",
    overlap_policy: str = "allow",
    max_runs: int | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    correlation_id: str | None = None,
    tenant: str | None = None,
    tags: Sequence[str] = (),
    description: str | None = None,
    key: str | None = None,
    **options: Any,
) -> Callable[[T], T]:
    """Attach a schedule specification to a task function.

    Exactly one trigger must be given: ``cron``, ``every``, ``at``,
    ``calendar_rule``, ``composite`` or ``on_event``. Multiple ``@schedule(...)``
    decorators may decorate the same function to express several schedules.
    Registration happens when the function is passed to
    :meth:`Scheduler.register`. ``scheduler.start()`` then creates the
    schedule, or updates the one a previous start stored, so each declaration
    has one schedule however often schedulers start.

    ``key`` names the declaration within its task, so that it is recognised
    after any edit. Without it, a declaration is recognised by its content or
    its position among the task's ``@schedule()`` decorators.

    Example::

        @schedule(cron="0 */6 * * *", timezone="Asia/Singapore")
        async def periodic_cleanup(): ...
    """
    triggers_given = [t for t in (cron, every, at, calendar_rule, composite, on_event) if t is not None]
    if len(triggers_given) != 1:
        raise ValueError(
            "schedule() requires exactly one trigger: cron=, every=, at=, calendar_rule=, "
            "composite= or on_event="
        )
    trigger: dict[str, Any]
    trigger_of_0_3: dict[str, Any] | None = None
    if cron is not None:
        trigger = {"type": "cron", "expression": cron}
    elif every is not None:
        if every <= 0:
            raise ValueError("'every' must be positive seconds")
        trigger = {"type": "interval", "every": float(every), "fixed_rate": bool(fixed_rate)}
        if jitter is not None:
            trigger["jitter"] = float(jitter)
        if align_to is not None:
            trigger["align_to"] = int(align_to)
    elif at is not None:
        trigger = {"type": "once", "run_at": at}
    elif composite is not None:
        from taskflow.scheduler.composite import (
            CompositeTrigger,
            composite_to_spec,
            spec_stored_by_0_3,
        )

        if not isinstance(composite, CompositeTrigger):
            raise ValueError("composite= requires a CompositeTrigger instance")
        trigger = composite_to_spec(composite)
        old_trigger = spec_stored_by_0_3(composite)
        if old_trigger != trigger:
            trigger_of_0_3 = old_trigger
    elif on_event is not None:
        trigger = {"type": "event", "event_type": on_event}
    else:
        from taskflow.scheduler.triggers import build_trigger, trigger_to_spec

        built = build_trigger(
            {"type": "calendar", "rule": calendar_rule}, default_timezone=timezone or "UTC"
        )
        trigger = trigger_to_spec(built, timezone=timezone)

    spec = ScheduleSpec(
        trigger=trigger,
        timezone=timezone,
        queue=queue,
        priority=priority,
        misfire_policy=misfire_policy,
        max_runs=max_runs,
        start_at=start_at,
        end_at=end_at,
        correlation_id=correlation_id,
        tenant=tenant,
        overlap_policy=overlap_policy,
        tags=tuple(tags),
        description=description,
        options=dict(options),
        key=key,
        trigger_of_0_3=trigger_of_0_3,
    )

    def decorator(target: T) -> T:
        if not callable(target):
            _reject_bare_usage()
        existing: list[ScheduleSpec] = list(getattr(target, "__taskflow_schedules__", ()))
        if key is not None and any(other.key == key for other in existing):
            raise ValueError(f"@schedule(key={key!r}) is used twice on the same task")
        existing.append(spec)
        target.__taskflow_schedules__ = existing  # type: ignore[attr-defined]
        return target

    return decorator


# --------------------------------------------------------------------------- #
# @middleware(...)
# --------------------------------------------------------------------------- #
def middleware(
    *,
    priority: int = 100,
    enabled: bool = True,
) -> Callable[[type[T]], type[T]]:
    """Annotate a middleware class with ordering/enablement configuration.

    Example::

        @middleware(priority=100, enabled=True)
        class LoggingMiddleware:
            async def before_execution(self, context, definition): ...
    """

    def decorator(cls: type[T]) -> type[T]:
        if not isinstance(cls, type):
            _reject_bare_usage()
        cls.__taskflow_middleware__ = {"priority": priority, "enabled": enabled}  # type: ignore[attr-defined]
        cls.priority = priority  # type: ignore[attr-defined]
        cls.enabled = enabled  # type: ignore[attr-defined]
        return cls

    return decorator


# --------------------------------------------------------------------------- #
# @worker(...)
# --------------------------------------------------------------------------- #
def worker(
    *,
    queues: Sequence[str] = ("default",),
    concurrency: int = 10,
    name: str | None = None,
) -> Callable[[type[T]], type[T]]:
    """Annotate a worker configuration class.

    The decorator records defaults consumed by the CLI/manager; it does not
    start anything by itself.
    """

    def decorator(cls: type[T]) -> type[T]:
        if not isinstance(cls, type):
            _reject_bare_usage()
        cls.__taskflow_worker__ = {  # type: ignore[attr-defined]
            "queues": tuple(queues),
            "concurrency": concurrency,
            "name": name,
        }
        return cls

    return decorator


# --------------------------------------------------------------------------- #
# @on_event(...)
# --------------------------------------------------------------------------- #
def on_event(*event_types: type) -> Callable[[T], T]:
    """Mark a handler for auto-registration with the scheduler event bus.

    Example::

        @on_event(TaskSucceeded)
        async def record_completion(event: TaskSucceeded) -> None: ...
    """
    if not event_types:
        raise ValueError("on_event() needs at least one event type")

    def decorator(handler: T) -> T:
        if not callable(handler):
            _reject_bare_usage()
        handler.__taskflow_event_handlers__ = tuple(event_types)  # type: ignore[attr-defined]
        return handler

    return decorator
