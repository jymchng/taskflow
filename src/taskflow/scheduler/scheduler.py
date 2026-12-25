"""The :class:`Scheduler` facade: taskflow's central public API.

Owns the registry, backends, engine, dispatcher, middleware, events, limits
and workflow runtime, and exposes the user-facing operations:

* ``@task()``/``@schedule()`` registration (explicit, deterministic);
* ``enqueue`` / ``enqueue_at`` / ``schedule_once`` / ``schedule_interval`` /
  ``schedule_cron`` / ``schedule_calendar``;
* schedule management (pause/resume/cancel/delete/get/list/reschedule);
* administrative inspection (tasks, executions, workers, queues, dead
  letters) with filters and pagination;
* handle-backed result retrieval, waiting and cancellation.

Backend composition is explicit (PRD 17.2)::

    scheduler = Scheduler(
        queue=RedisQueue(...),
        persistence=PostgresPersistence(...),
        results=PostgresResultStore(...),
        executor=AsyncioExecutor(...),
    )
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from typing import Any

from taskflow._utils import new_id, to_utc, utcnow
from taskflow.app_events import ApplicationEvent, ApplicationEventEngine
from taskflow.config.settings import SchedulerConfig
from taskflow.core.handle import TaskHandle
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import Headers, TaskMessage
from taskflow.core.registry import TaskRegistry
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.core.task import TaskDefinition
from taskflow.dispatcher.dispatcher import Dispatcher
from taskflow.dispatcher.routing import Router, RoutingStrategy
from taskflow.events.bus import EventBus, Subscription
from taskflow.exceptions import (
    ConfigurationError,
    LeaseLostError,
    NotFoundError,
    PayloadTooLargeError,
    ScheduleNotFoundError,
    SerializationError,
    TaskNotFoundError,
)
from taskflow.execution.asyncio_executor import AsyncioExecutor
from taskflow.execution.executor import Executor
from taskflow.limits.concurrency import LimitsEnforcer
from taskflow.middleware.manager import MiddlewareManager
from taskflow.observability.health import HealthRegistry
from taskflow.observability.metrics import InMemoryMetricsCollector
from taskflow.persistence.models import (
    AuditRecord,
    ExecutionClaim,
    ScheduleRecord,
    WorkerRecord,
)
from taskflow.persistence.protocols import InvocationFilter, Page
from taskflow.results.protocols import ResultRecord
from taskflow.scheduler.coordinator import ScheduleCoordinator
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.declarations import (
    MARKER,
    Declaration,
    Plan,
    apply_declaration,
    marker_of,
    plan_declarations,
)
from taskflow.scheduler.engine import SchedulerEngine
from taskflow.scheduler.schedules import Schedule, ScheduleSpec
from taskflow.scheduler.triggers import OnceTrigger, build_trigger, trigger_to_spec
from taskflow.secrets import redact_arguments
from taskflow.serialization.registry import SerializerRegistry
from taskflow.worker.worker import Worker
from taskflow.workflow.runtime import ACCEPTED_WORK, WorkflowRuntime
from taskflow.workflow.workflow import Step, Workflow, WorkflowHandle

logger = logging.getLogger("taskflow.scheduler")

_UNSUCCESSFUL = frozenset({TaskState.FAILED, TaskState.TIMED_OUT, TaskState.CANCELLED})
#: How long ``result()`` waits for the error of a task already marked unsuccessful.
_RESULT_GRACE_SECONDS = 1.0

#: ``list_schedules`` limit that reads everything in one consistent page.
_ALL_SCHEDULES = 2**31 - 1
#: How often one task's declarations are planned anew after a lost write.
_DECLARATION_ATTEMPTS = 50
#: How often a change of one schedule starts over after a concurrent one.
_CHANGE_ATTEMPTS = 10

__all__ = ["BulkRetryResult", "Scheduler"]

#: Dead letters read per call by ``bulk_retry_dead_letters``.
_DEAD_LETTER_PAGE = 10_000


class BulkRetryResult(list[str]):
    """Ids of the retried dead letters; ``failed`` maps the others to the reason."""

    def __init__(self) -> None:
        super().__init__()
        self.failed: dict[str, str] = {}


class Scheduler:
    """Composable, backend-agnostic scheduler/executor entry point."""

    def __init__(
        self,
        *,
        config: SchedulerConfig | None = None,
        queue: Any | None = None,
        persistence: Any | None = None,
        results: Any | None = None,
        executor: Executor | None = None,
        coordination: Any | None = None,
        routing: Router | Mapping[str, str] | RoutingStrategy | None = None,
        registry: TaskRegistry | None = None,
        middlewares: Sequence[Any] = (),
        clock: Any | None = None,
    ) -> None:
        if isinstance(config, dict):
            config = SchedulerConfig.from_dict(config)
        self.config = config or SchedulerConfig()
        self.config.validate()
        self.clock = clock  # injectable Clock; None -> backend clocks (SystemClock default)
        self.registry = registry or TaskRegistry()
        self.events = EventBus()
        self.event_engine = ApplicationEventEngine(self)
        self.middlewares = MiddlewareManager()
        for middleware_item in middlewares:
            self.middlewares.add_global(middleware_item)
        self.metrics = InMemoryMetricsCollector()
        if self.config.metrics_enabled:
            from taskflow.middleware.builtins import MetricsMiddleware, TimingMiddleware

            self.middlewares.add_global(TimingMiddleware())
            self.middlewares.add_global(MetricsMiddleware(self.metrics))

        # Backends (explicit composition; memory defaults for local use).
        self.queue = queue or _default_queue_backend()
        self.persistence = persistence or _default_persistence_backend()
        self.results = results or _default_result_backend()
        self.executor = executor or AsyncioExecutor(
            concurrency=self.config.executor_concurrency()
        )
        self.router = _normalize_router(routing, self.config)
        self.serializers = SerializerRegistry(
            json_allowed_imports=self.config.serialization_allowed_imports or None,
            json_allow_all=self.config.serialization_allow_all,
        )
        self.coordination = coordination or _default_coordination()
        # Process-wide circuit breaker registry (PRD 8.3) — shared by every
        # worker in this process; keyed by breaker name.
        from taskflow.reliability.circuit import CircuitBreakerRegistry

        self.circuit_breakers = CircuitBreakerRegistry()
        self.limits = LimitsEnforcer(
            coordination=self.coordination,
            distributed=_is_distributed(self.coordination),
            queue_limits=dict(self.config.queue_limits),
            global_limit=self.config.global_concurrency,
            rate_wait_timeout=self.config.rate_wait_timeout,
        )
        self.tracing: Any = None
        self.health_registry = HealthRegistry()
        self._register_builtin_health_checks()

        self.dispatcher = Dispatcher(self.queue, self.persistence)
        self._started = False
        self._start_lock = asyncio.Lock()
        self._outbox_dispatch: bool | None = None
        self._declared_schedules: dict[str, list[ScheduleSpec]] = {}
        self._engine: SchedulerEngine | None = None
        self._coordinator: ScheduleCoordinator | None = None
        self._workflows = WorkflowRuntime(self)
        self._builtin_worker: Any | None = None
        self.scheduler_id = self.config.scheduler_id or new_id("sched")

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    async def start(self) -> None:
        """Connect backends, validate capabilities, start the engine."""
        async with self._start_lock:
            if self._started:
                return
            await self.queue.connect()
            await self.persistence.connect()
            await self.results.connect()
            connect_coordination = getattr(self.coordination, "connect", None)
            if connect_coordination is not None:
                await connect_coordination()
            await self.executor.start()
            self._validate_backend_capabilities()
            self._outbox_dispatch = None  # backends are final from here on
            if self.config.engine_enabled:
                self._coordinator = ScheduleCoordinator(
                    self.persistence,
                    scheduler_id=self.scheduler_id,
                    lease_seconds=self.config.scheduler_lease_seconds,
                    coordination=self.coordination,
                    leader_lock_key="taskflow:scheduler:leader" if self.config.scheduler_leader_lock else None,
                )
                self._engine = SchedulerEngine(
                    persistence=self.persistence,
                    queue=self.queue,
                    dispatcher=self.dispatcher,
                    coordinator=self._coordinator,
                    submit=self._submit_fire,
                    events=self.events,
                    clock=self.clock,
                    cancel=self.handle_cancel,
                    recover_workflows=self._workflows.recover,
                    tick_interval=self.config.tick_interval,
                    misfire_grace_seconds=self.config.misfire_grace_seconds,
                    catchup_limit=self.config.misfire_catchup_limit,
                    claim_limit=self.config.dispatch_batch_size,
                    queue_recovery_interval=self.config.queue_recovery_interval,
                    cleanup_interval=self.config.cleanup_interval,
                    worker_heartbeat_timeout=self.config.worker_heartbeat_timeout,
                    due_index_refresh_interval=self.config.due_index_refresh_interval,
                    default_misfire_policy=self.config.default_misfire_policy,
                    results=self.results,
                    retention_days=self._retention_days(),
                )
                # Before the first tick, so a changed declaration never fires as it was.
                await self._sync_declared_schedules()
                await self._engine.start()
            self._started = True  # builtin worker calls _ensure_started()
            if self.config.builtin_worker:
                queue_names = await self.list_queues()
                self._builtin_worker = Worker(
                    scheduler=self,
                    queues=tuple(queue_names),
                    concurrency=self.config.worker_concurrency,
                    adaptive=self.config.worker_adaptive_config(),
                    heartbeat_interval=max(1.0, self.config.worker_heartbeat_timeout / 4),
                    poll_timeout=0.05,
                )
                await self._builtin_worker.start()
            self.events.emit(_event("SchedulerStarted", scheduler_id=self.scheduler_id))
            logger.info("scheduler %s started (queue=%s persistence=%s)",
                        self.scheduler_id, type(self.queue).__name__, type(self.persistence).__name__)

    async def stop(self, *, grace: float = 30.0) -> None:
        """Stop the engine and executors, then close backends."""
        if self._builtin_worker is not None:
            await self._builtin_worker.stop(grace=grace)
            self._builtin_worker = None
        if self._engine is not None:
            await self._engine.stop()
            self._engine = None
        await self.executor.stop(grace=grace)
        if self._started:
            self.events.emit(_event("SchedulerStopped", scheduler_id=self.scheduler_id))
        drain = getattr(self.events, "drain", None)
        if drain is not None:
            try:
                await drain(timeout=5.0)
            except Exception:  # pragma: no cover
                pass
        for backend in (self.queue, self.persistence, self.results):
            close = getattr(backend, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:  # pragma: no cover
                    logger.warning("error closing %s", type(backend).__name__, exc_info=True)
        coordination_close = getattr(self.coordination, "close", None)
        if coordination_close is not None:
            try:
                await coordination_close()
            except Exception:  # pragma: no cover
                pass
        self._started = False

    async def _ensure_started(self) -> None:
        if not self._started:
            raise ConfigurationError(
                "scheduler is not started; call `await scheduler.start()` first"
            )

    def _validate_backend_capabilities(self) -> None:
        queue_capabilities = self.queue.capabilities()
        missing = queue_capabilities.supports("acknowledgement", "at_least_once")
        if missing:
            from taskflow.exceptions import UnsupportedCapabilityError

            raise UnsupportedCapabilityError(
                f"queue backend {type(self.queue).__name__} cannot deliver reliably: "
                f"missing {missing}"
            )

    def _retention_days(self) -> float | None:
        """``retention_days``, or ``None`` with a warning if the backend cannot do it."""
        days = self.config.retention_days
        if days is None or getattr(self.persistence.capabilities(), "retention", False):
            return days
        logger.warning(
            "retention_days=%g has no effect: %s does not declare the retention capability, "
            "so finished tasks are kept",
            days,
            type(self.persistence).__name__,
        )
        return None

    def _register_builtin_health_checks(self) -> None:
        async def _queue_health() -> dict[str, Any]:
            return await self.queue.health()

        async def _persistence_health() -> dict[str, Any]:
            return await self.persistence.health()

        self.health_registry.register("queue", _queue_health)
        self.health_registry.register("persistence", _persistence_health)

    async def health(self) -> dict[str, Any]:
        """Aggregate readiness of all configured subsystems."""
        report = await self.health_registry.overall()
        if self._engine is not None:
            report["engine"] = {
                "ticks": self._engine.ticks,
                "fires_dispatched": self._engine.fires_dispatched,
                "schedules_processed": self._engine.schedules_processed,
                "tick_timing_ms": self._engine.snapshot()["tick_timing_ms"],
            }
        return report

    @property
    def builtin_worker(self) -> Any | None:
        """The in-process worker when ``builtin_worker`` is enabled and started."""
        return self._builtin_worker

    # ------------------------------------------------------------------ #
    # Registration
    # ------------------------------------------------------------------ #
    def register(
        self,
        task: TaskDefinition | Callable[..., Any],
        *,
        name: str | None = None,
        replace: bool = False,
    ) -> TaskDefinition:
        """Register a task (decorated or plain callable).

        Attached ``@schedule()`` specs are collected; :meth:`start` creates
        their schedules, or updates the ones already stored. Duplicate names
        raise ``DuplicateTaskError`` unless ``replace=True``.
        """
        target = task
        definition = self.registry.register_function(
            target,  # type: ignore[arg-type]
            name=name,
            on_duplicate="replace" if replace else None,
        )
        self._declared_schedules[definition.name] = list(
            getattr(target, "__taskflow_schedules__", ()) or ()
        )
        app_handlers = getattr(target, "__taskflow_app_handlers__", ()) or ()
        for _spec in app_handlers:
            self.event_engine.register(target)
        self.events.emit(
            _event("TaskRegistered", task_name=definition.name)
        )
        return definition

    def task(self, **opts: Any) -> Callable[[Any], Any]:
        """Decorator factory combining ``taskflow.task(**opts)`` with
        registration on this scheduler (parentheses mandatory)."""

        def decorator(target: Any) -> Any:
            from taskflow.decorators import task as _task_decorator

            decorated = _task_decorator(**opts)(target)
            self.register(decorated)
            return decorated

        return decorator

    def register_module(self, module: Any) -> list[TaskDefinition]:
        """Register every ``@task()``-decorated callable found in *module*.

        Deterministic: module attribute order (definition order). Attached
        schedule specs and event handlers are collected as well.
        """
        import inspect as _inspect

        if isinstance(module, str):
            import importlib

            module = importlib.import_module(module)
        registered: list[TaskDefinition] = []
        for value in vars(module).values():
            if _inspect.isfunction(value) or _inspect.ismethod(value):
                definition = getattr(value, "__taskflow_definition__", None)
                if definition is not None:
                    registered.append(self.register(value))
                    continue
            elif _inspect.isclass(value):
                continue
            handlers = getattr(value, "__taskflow_event_handlers__", None)
            if handlers:
                for event_type in handlers:
                    self.on(event_type, value)
            app_handlers = getattr(value, "__taskflow_app_handlers__", None)
            if app_handlers and not getattr(value, "__taskflow_definition__", None):
                self.event_engine.register(value)
        return registered

    def add_middleware(
        self, middleware_item: Any, *, task: str | None = None, queue: str | None = None
    ) -> None:
        if task is not None:
            self.middlewares.add_for_task(task, middleware_item)
        elif queue is not None:
            self.middlewares.add_for_queue(queue, middleware_item)
        else:
            self.middlewares.add_global(middleware_item)

    async def emit_event(
        self,
        event_type: str,
        payload: Mapping[str, Any] | None = None,
        *,
        attributes: Mapping[str, Any] | None = None,
        tenant: str | None = None,
        correlation_id: str | None = None,
        source: str = "application",
        version: int = 1,
        event_id: str | None = None,
    ) -> ApplicationEvent:
        """Emit one application event (persisted, routed, replayable).

        Fires matching ``@event_handler`` handlers (at-least-once, retries,
        dead-letter) and any ``EventTrigger`` schedules via the engine.
        """
        event = ApplicationEvent(
            event_type=event_type,
            payload=dict(payload or {}),
            attributes=dict(attributes or {}),
            tenant=tenant,
            correlation_id=correlation_id,
            source=source,
            version=version,
            event_id=event_id or "",
        )
        await self.event_engine.emit(event)
        # In-process notification for the same event. This is a bridge to the
        # durable log, not a second copy of it: history/replay guarantees stay
        # with ApplicationEventEngine.
        self.events.emit(
            _event(
                "ApplicationEventEmitted",
                event_type=event.event_type,
                event_id=event.event_id,
                payload=dict(event.payload),
                tenant=event.tenant,
                correlation_id=event.correlation_id,
            )
        )
        # Workflows suspended on a wait_for_event step resume from this event.
        await self._workflows.deliver_event(event.event_type, dict(event.payload))
        return event

    def on(self, event_type: type, handler: Callable[[Any], Any]) -> Subscription:
        """Register an exact-type event handler; returns a subscription handle."""
        return self.events.on(event_type, handler)

    def subscribe(
        self,
        handler: Callable[[Any], Any],
        event: type | str | None = None,
        *,
        pattern: str | None = None,
        where: Callable[[Any], bool] | None = None,
        replay: bool | int = False,
    ) -> Subscription:
        """Subscribe to lifecycle events (typed, wildcard and/or filtered).

        See :class:`taskflow.events.bus.EventBus` for matching and replay
        semantics. The returned handle is callable, has ``unsubscribe()`` and
        works as a context manager.
        """
        return self.events.subscribe(
            handler, event, pattern=pattern, where=where, replay=replay
        )

    def unsubscribe(self, subscription: Subscription | Callable[[], object]) -> None:
        """Remove a subscription created by :meth:`subscribe`/:meth:`on`."""
        self.events.unsubscribe(subscription)

    # ------------------------------------------------------------------ #
    # Dispatch: enqueue / schedules
    # ------------------------------------------------------------------ #
    async def enqueue(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        *args: Any,
        options: Mapping[str, Any] | None = None,
        delay: float | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        tenant: str | None = None,
        tags: Sequence[str] = (),
        workflow_id: str | None = None,
        parent_task_id: str | None = None,
        queue: str | None = None,
        priority: int | None = None,
        timeout: float | None = None,
        retries: int | None = None,
        **call_kwargs: Any,
    ) -> TaskHandle:
        """Enqueue a task for execution (immediately or after ``delay``).

        Reserved keyword arguments (``delay``, ``options``, ...) are taskflow
        options; if a task argument collides with one, pass the argument
        positionally or through ``options``. Returns a :class:`TaskHandle`.

        ``options["invocation_id"]`` is reserved for the workflow runtime,
        which saves the id before enqueuing.
        """
        await self._ensure_started()
        definition = self.registry.resolve(task)
        merged_options: dict[str, Any] = dict(options or {})
        if queue is not None:
            merged_options["queue"] = queue
        queue_name = self.router.route(
            definition.name, definition=definition, options=merged_options
        )
        effective_priority = (
            priority
            if priority is not None
            else merged_options.get("priority", definition.priority)
        )
        effective_timeout = (
            timeout
            if timeout is not None
            else merged_options.get("timeout", definition.timeout)
        )
        effective_retries = (
            retries
            if retries is not None
            else merged_options.get("retries", definition.retries)
        )
        now = await self.persistence.now()
        invocation = TaskInvocation(
            id=merged_options.get("invocation_id") or new_id("inv"),
            task_name=definition.name,
            args=args,
            kwargs=dict(call_kwargs),
            queue=queue_name,
            priority=int(effective_priority),
            status=TaskState.QUEUED,
            created_at=now,
            attempts=0,
            max_attempts=(effective_retries or 0) + 1,
            timeout=float(effective_timeout) if effective_timeout is not None else None,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            tenant=tenant or definition.tenant,
            tags=tuple(tags) or definition.tags,
            workflow_id=workflow_id,
            parent_task_id=parent_task_id,
        )
        message = self._build_message(invocation, delay)
        await self.middlewares.run_before_enqueue(invocation, definition)
        if not merged_options.get(ACCEPTED_WORK):
            try:
                self._check_payload(definition.name, invocation.args, invocation.kwargs)
            except PayloadTooLargeError:
                # A replay of an accepted request creates no work: answer it.
                if not idempotency_key:
                    raise
                replayed = await self.persistence.get_idempotent_invocation(
                    self._idempotency_key(definition, idempotency_key)
                )
                if replayed is None:
                    raise
                return TaskHandle(id=replayed.id, _ops=self)

        if idempotency_key:
            existing = await self.persistence.insert_idempotent_invocation(
                invocation,
                key=self._idempotency_key(definition, idempotency_key),
                expires_at=now + _seconds(definition.idempotency_ttl or 86_400.0),
            )
            if existing is not None:
                return TaskHandle(id=existing.id, _ops=self)
            await self._dispatch_or_outbox(invocation, message)
        else:
            await self._dispatch_or_outbox(invocation, message)
        self.metrics.incr("taskflow_tasks_enqueued")
        self.events.emit(
            _event(
                "TaskEnqueued",
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                queue=invocation.queue,
                delay=delay,
                idempotency_key=idempotency_key,
            )
        )
        return TaskHandle(id=invocation.id, _ops=self)

    async def enqueue_at(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        *args: Any,
        at: datetime | None = None,
        datetime: datetime | None = None,
        correlation_id: str | None = None,
        tenant: str | None = None,
        tags: Sequence[str] = (),
        misfire_policy: str = "fire_once",
        **call_kwargs: Any,
    ) -> TaskHandle:
        """Execute at an exact time (persisted one-shot schedule).

        ``at`` is preferred; ``datetime`` is accepted for PRD example
        compatibility. Exactly one must be provided.
        """
        if (at is None) == (datetime is None):
            raise ValueError("provide exactly one of at= / datetime=")
        run_at = at if at is not None else datetime
        assert run_at is not None
        return await self.schedule_once(
            task,
            *args,
            run_at=run_at,
            correlation_id=correlation_id,
            tenant=tenant,
            tags=tags,
            misfire_policy=misfire_policy,
            **call_kwargs,
        )

    async def schedule_once(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        *args: Any,
        run_at: datetime,
        misfire_policy: str = "fire_once",
        queue: str | None = None,
        correlation_id: str | None = None,
        tenant: str | None = None,
        tags: Sequence[str] = (),
        description: str | None = None,
        **call_kwargs: Any,
    ) -> TaskHandle:
        """Schedule one execution at *run_at*, durable across restarts.

        The invocation record is created immediately (state ``SCHEDULED``) and
        dispatched by the engine when due. Misfires follow the configured
        policy.
        """
        return await self._schedule_once(
            task,
            args,
            call_kwargs,
            run_at=run_at,
            misfire_policy=misfire_policy,
            queue=queue,
            correlation_id=correlation_id,
            tenant=tenant,
            tags=tags,
            description=description,
        )

    async def _schedule_once(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        run_at: datetime,
        misfire_policy: str = "fire_once",
        queue: str | None = None,
        correlation_id: str | None = None,
        tenant: str | None = None,
        tags: Sequence[str] = (),
        description: str | None = None,
    ) -> TaskHandle:
        """:meth:`schedule_once` for task arguments of any name."""
        await self._ensure_started()
        definition = self.registry.resolve(task)
        run_at_utc = to_utc(run_at)
        now = await self.persistence.now()
        invocation_id = new_id("inv")
        queue_name = queue or self.router.route(definition.name, definition=definition)
        invocation = TaskInvocation(
            id=invocation_id,
            task_name=definition.name,
            args=args,
            kwargs=dict(kwargs),
            queue=queue_name,
            priority=definition.priority,
            status=TaskState.SCHEDULED,
            created_at=now,
            scheduled_at=run_at_utc,
            attempts=0,
            max_attempts=(definition.retries or 0) + 1,
            timeout=definition.timeout,
            correlation_id=correlation_id,
            tenant=tenant or definition.tenant,
            tags=tuple(tags) or definition.tags,
        )
        await self.middlewares.run_before_enqueue(invocation, definition)
        self._check_payload(definition.name, invocation.args, invocation.kwargs)
        spec = ScheduleSpec(
            trigger={"type": "once", "run_at": run_at_utc.isoformat()},
            timezone="UTC",
            queue=queue_name,
            priority=definition.priority,
            misfire_policy=misfire_policy,
            correlation_id=correlation_id,
            tags=tuple(tags) or definition.tags,
            description=description,
            args=args,
            kwargs=dict(kwargs),
            options={"invocation_id": invocation_id},
        )
        await self._create_schedule(definition.name, spec, invocation=invocation)
        self.events.emit(
            _event(
                "TaskScheduled",
                invocation_id=invocation_id,
                task_name=definition.name,
                run_at=run_at_utc,
            )
        )
        return TaskHandle(id=invocation_id, _ops=self)

    async def schedule_interval(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        *,
        every: float,
        fixed_rate: bool = True,
        jitter: float | None = None,
        align_to: int | None = None,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        timezone: str | None = None,
        queue: str | None = None,
        misfire_policy: str = "fire_once",
        max_runs: int | None = None,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        correlation_id: str | None = None,
        overlap_policy: str = "allow",
        tenant: str | None = None,
        tags: Sequence[str] = (),
        description: str | None = None,
    ) -> Schedule:
        """Recurring execution every *every* seconds (fixed rate or delay).

        *jitter* shifts each fire by a random part of that many seconds;
        *align_to* anchors a fixed-rate grid to multiples of that many seconds
        of wall-clock time.
        """
        trigger: dict[str, Any] = {"type": "interval", "every": every, "fixed_rate": fixed_rate}
        if jitter is not None:
            trigger["jitter"] = jitter
        if align_to is not None:
            trigger["align_to"] = align_to
        spec = ScheduleSpec(
            trigger=trigger,
            timezone=timezone,
            queue=queue,
            misfire_policy=misfire_policy,
            max_runs=max_runs,
            start_at=start_at,
            end_at=end_at,
            correlation_id=correlation_id,
            overlap_policy=overlap_policy,
            tenant=tenant,
            tags=tuple(tags),
            description=description,
            args=tuple(args),
            kwargs=dict(kwargs or {}),
        )
        return await self._create_schedule_named(task, spec)

    async def schedule_cron(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        *,
        cron: str,
        timezone: str | None = None,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        queue: str | None = None,
        misfire_policy: str = "fire_once",
        max_runs: int | None = None,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        correlation_id: str | None = None,
        overlap_policy: str = "allow",
        tenant: str | None = None,
        tags: Sequence[str] = (),
        description: str | None = None,
    ) -> Schedule:
        """Cron-based recurring execution (5-field expression, timezone aware)."""
        spec = ScheduleSpec(
            trigger={"type": "cron", "expression": cron, "timezone": timezone or self.config.timezone},
            timezone=timezone or self.config.timezone,
            queue=queue,
            misfire_policy=misfire_policy,
            max_runs=max_runs,
            start_at=start_at,
            end_at=end_at,
            correlation_id=correlation_id,
            overlap_policy=overlap_policy,
            tenant=tenant,
            tags=tuple(tags),
            description=description,
            args=tuple(args),
            kwargs=dict(kwargs or {}),
        )
        return await self._create_schedule_named(task, spec)

    async def schedule_calendar(
        self,
        task: str | TaskDefinition | Callable[..., Any],
        *,
        rule: Any,
        timezone: str | None = None,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        queue: str | None = None,
        misfire_policy: str = "fire_once",
        max_runs: int | None = None,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        correlation_id: str | None = None,
        overlap_policy: str = "allow",
        tenant: str | None = None,
        tags: Sequence[str] = (),
        description: str | None = None,
    ) -> Schedule:
        """Calendar-based recurring execution (see ``taskflow.scheduler.calendar``)."""
        from taskflow.scheduler.calendar import CalendarRule
        from taskflow.scheduler.triggers import build_trigger as _build

        if not isinstance(rule, CalendarRule):
            raise TypeError("rule must be a CalendarRule")
        built = _build({"type": "calendar", "rule": _rule_to_dict(rule)}, default_timezone=timezone or self.config.timezone)
        spec = ScheduleSpec(
            trigger=trigger_to_spec(built, timezone=timezone or self.config.timezone),
            timezone=timezone or self.config.timezone,
            queue=queue,
            misfire_policy=misfire_policy,
            max_runs=max_runs,
            start_at=start_at,
            end_at=end_at,
            correlation_id=correlation_id,
            overlap_policy=overlap_policy,
            tenant=tenant,
            tags=tuple(tags),
            description=description,
            args=tuple(args),
            kwargs=dict(kwargs or {}),
        )
        return await self._create_schedule_named(task, spec)

    # -- schedule management ------------------------------------------------
    def _note_schedule_saved(self, record: ScheduleRecord) -> None:
        """Keep the engine's due index (SCH-011) in sync after a mutation."""
        if self._engine is not None:
            self._engine.note_schedule_saved(record)

    def _note_schedule_removed(self, schedule_id: str) -> None:
        if self._engine is not None:
            self._engine.note_schedule_removed(schedule_id)

    async def pause_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        await self._ensure_started()
        if not await self.persistence.update_schedule_status(schedule_id, ScheduleStatus.PAUSED):
            raise ScheduleNotFoundError(schedule_id)
        self._note_schedule_removed(schedule_id)
        self.events.emit(_event("SchedulePaused", schedule_id=schedule_id))
        await self._audit("schedule.pause", "schedule", schedule_id, actor=actor)

    async def _change_schedule(
        self, schedule_id: str, change: Callable[[ScheduleRecord, datetime], bool]
    ) -> ScheduleRecord:
        """Apply *change* to the stored record and save it as one atomic step.

        If the record changed since it was read, *change* runs again on the new
        one. It returns whether there is anything to save.
        """
        for _attempt in range(_CHANGE_ATTEMPTS):
            stored = await self.get_schedule_record(schedule_id)
            if stored is None:
                raise ScheduleNotFoundError(schedule_id)
            # A copy: the memory backend hands out the record it stores.
            record = dataclasses.replace(stored)
            expected_revision = stored.revision
            if not change(record, to_utc(await self.persistence.now())):
                return record
            if await self._compare_and_save(record, expected_revision=expected_revision):
                self._note_schedule_saved(record)
                return record
        raise ConfigurationError(f"schedule {schedule_id} kept changing; nothing was saved")

    async def resume_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        """Let a schedule fire again, from its next run that is still ahead.

        Runs missed while it was paused are skipped, except that of a one-off.
        A schedule whose ``end_at`` leaves no further run becomes ``COMPLETED``.
        """
        await self._ensure_started()
        resumed = False

        def resume(record: ScheduleRecord, now: datetime) -> bool:
            nonlocal resumed
            resumed = record.status is not ScheduleStatus.ACTIVE or record.next_run_at is None
            if not resumed:
                return False  # a run that is due stays due
            trigger = build_trigger(record.trigger, default_timezone=record.timezone)
            record.next_run_at = _next_run(record, trigger, now)
            ended = (
                record.end_at is not None
                and record.next_run_at is not None
                and to_utc(record.next_run_at) > to_utc(record.end_at)
            )
            record.status = ScheduleStatus.COMPLETED if ended else ScheduleStatus.ACTIVE
            return True

        record = await self._change_schedule(schedule_id, resume)
        if not resumed:
            return
        if record.status is ScheduleStatus.COMPLETED:
            logger.info("schedule %s ended at %s; it has no run left", schedule_id, record.end_at)
        else:
            self.events.emit(_event("ScheduleResumed", schedule_id=schedule_id))
        await self._audit(
            "schedule.resume",
            "schedule",
            schedule_id,
            actor=actor,
            details={"status": record.status.value},
        )

    async def cancel_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        await self._ensure_started()
        if not await self.persistence.update_schedule_status(schedule_id, ScheduleStatus.COMPLETED):
            raise ScheduleNotFoundError(schedule_id)
        self._note_schedule_removed(schedule_id)
        await self._audit("schedule.cancel", "schedule", schedule_id, actor=actor)

    async def delete_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        await self._ensure_started()
        if not await self.persistence.delete_schedule(schedule_id):
            raise ScheduleNotFoundError(schedule_id)
        self._note_schedule_removed(schedule_id)
        self.events.emit(_event("ScheduleDeleted", schedule_id=schedule_id))
        await self._audit("schedule.delete", "schedule", schedule_id, actor=actor)

    async def get_schedule_record(self, schedule_id: str) -> ScheduleRecord | None:
        return await self.persistence.get_schedule(schedule_id)

    async def get_schedule(self, schedule_id: str) -> Schedule | None:
        record = await self.persistence.get_schedule(schedule_id)
        return Schedule(self, record) if record is not None else None

    async def list_schedules(
        self, *, status: ScheduleStatus | str | None = None, limit: int = 100, offset: int = 0
    ) -> Page:
        if isinstance(status, str):
            status = ScheduleStatus(status)
        return await self.persistence.list_schedules(status=status, limit=limit, offset=offset)

    async def reschedule_schedule(
        self,
        schedule_id: str,
        *,
        trigger: Mapping[str, Any] | None = None,
        timezone: str | None = None,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        max_runs: int | None = None,
        misfire_policy: str | None = None,
        queue: str | None = None,
        priority: int | None = None,
    ) -> None:
        """Change the given settings and activate the schedule.

        The next run is computed anew only if the timing changed.
        """
        changes = {
            "trigger": trigger,
            "timezone": timezone,
            "start_at": to_utc(start_at) if start_at is not None else None,
            "end_at": to_utc(end_at) if end_at is not None else None,
            "max_runs": max_runs,
            "misfire_policy": misfire_policy,
            "queue": queue,
            "priority": priority,
        }
        given = {name: value for name, value in changes.items() if value is not None}
        await self._edit_schedule(schedule_id, {**given, "status": ScheduleStatus.ACTIVE})

    async def _edit_schedule(self, schedule_id: str, changes: Mapping[str, Any]) -> ScheduleRecord:
        """Set the fields in *changes*, ``None`` included; keep all others.

        Without a ``status`` in *changes*, a paused schedule stays paused.
        """
        return await self._change_schedule(
            schedule_id, lambda record, now: _apply_changes(record, changes, now)
        )

    # -- schedule lifecycle extensions (PRD 4.7 / SCH-005) -----------------
    async def disable_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        """Disable a schedule: persists but never fires until re-enabled."""
        await self._ensure_started()
        if not await self.persistence.update_schedule_status(schedule_id, ScheduleStatus.DISABLED):
            raise ScheduleNotFoundError(schedule_id)
        self._note_schedule_removed(schedule_id)
        await self._audit("schedule.disable", "schedule", schedule_id, actor=actor)

    async def enable_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        await self._ensure_started()
        record = await self.persistence.get_schedule(schedule_id)
        if record is None:
            raise ScheduleNotFoundError(schedule_id)
        record.status = ScheduleStatus.ACTIVE
        await self.persistence.save_schedule(record)
        self._note_schedule_saved(record)
        await self._audit("schedule.enable", "schedule", schedule_id, actor=actor)

    async def clone_schedule(
        self, schedule_id: str, *, actor: str = "api", **overrides: Any
    ) -> Schedule:
        """Clone a schedule into a new active schedule (new identity)."""
        await self._ensure_started()
        record = await self.persistence.get_schedule(schedule_id)
        if record is None:
            raise ScheduleNotFoundError(schedule_id)
        spec = ScheduleSpec(
            trigger=dict(record.trigger),
            timezone=record.timezone,
            queue=record.queue,
            priority=record.priority,
            misfire_policy=record.misfire_policy,
            max_runs=record.max_runs,
            start_at=record.start_at,
            end_at=record.end_at,
            correlation_id=record.correlation_id,
            tags=tuple(record.tags),
            description=record.description,
            args=tuple(record.args),
            kwargs=dict(record.kwargs),
        )
        for key, value in overrides.items():
            if hasattr(spec, key):
                setattr(spec, key, value)
        cloned = await self._create_schedule(record.task_name, spec)
        await self._audit(
            "schedule.clone",
            "schedule",
            cloned.id,
            actor=actor,
            details={"source": schedule_id},
        )
        return cloned

    async def expire_schedule(self, schedule_id: str, *, actor: str = "api") -> None:
        """Expire now: the schedule completes and will not fire again."""
        await self._ensure_started()
        if not await self.persistence.update_schedule_status(schedule_id, ScheduleStatus.COMPLETED):
            raise ScheduleNotFoundError(schedule_id)
        self._note_schedule_removed(schedule_id)
        await self._audit("schedule.expire", "schedule", schedule_id, actor=actor)

    async def recalculate_schedule(self, schedule_id: str, *, actor: str = "api") -> datetime | None:
        """Recompute ``next_run_at`` from the trigger and current time."""
        await self._ensure_started()

        def recalculate(record: ScheduleRecord, now: datetime) -> bool:
            trigger = build_trigger(record.trigger, default_timezone=record.timezone)
            record.next_run_at = _next_run(record, trigger, now, keep=False)
            return True

        record = await self._change_schedule(schedule_id, recalculate)
        await self._audit("schedule.recalculate", "schedule", schedule_id, actor=actor)
        return record.next_run_at

    async def preview_schedule(
        self, schedule_id: str, *, occurrences: int = 5
    ) -> list[datetime]:
        """Upcoming fire times for a persisted schedule, without dispatching (SCH-009)."""
        await self._ensure_started()
        record = await self.persistence.get_schedule(schedule_id)
        if record is None:
            raise ScheduleNotFoundError(schedule_id)
        built = build_trigger(record.trigger, default_timezone=record.timezone)
        now = await self.persistence.now()
        anchor = record.start_at or record.created_at or now
        cursor = max(to_utc(now), to_utc(anchor))
        out: list[datetime] = []
        for _ in range(max(1, occurrences)):
            try:
                nxt = built.next_fire_time(
                    after=cursor, anchor=to_utc(anchor), last_fire=record.last_run_at
                )
            except ValueError:  # no further run can be computed: show the ones found
                if not out:
                    raise
                break
            if nxt is None:
                break
            out.append(to_utc(nxt))
            cursor = to_utc(nxt)
        return out

    async def preview_trigger(
        self,
        trigger: Mapping[str, Any] | Any,
        *,
        occurrences: int = 5,
        start_at: datetime | None = None,
        timezone: str | None = None,
    ) -> list[datetime]:
        """Preview fire times for a trigger spec (not yet persisted)."""
        spec = trigger if isinstance(trigger, Mapping) else trigger_to_spec(trigger, timezone=timezone)
        built = build_trigger(dict(spec), default_timezone=timezone or self.config.timezone)
        now = await self.persistence.now()
        anchor = start_at or now
        cursor = max(to_utc(now), to_utc(anchor))
        out: list[datetime] = []
        for _ in range(max(1, occurrences)):
            try:
                nxt = built.next_fire_time(after=cursor, anchor=to_utc(anchor), last_fire=None)
            except ValueError:
                if not out:
                    raise
                break
            if nxt is None:
                break
            out.append(to_utc(nxt))
            cursor = to_utc(nxt)
        return out

    # -- audit (PRD 17.4) ---------------------------------------------------
    async def _audit(
        self,
        action: str,
        target_type: str,
        target_id: str,
        *,
        actor: str = "api",
        details: Mapping[str, Any] | None = None,
        tenant: str | None = None,
    ) -> None:
        """Append an audit record for a manual/administrative action.

        Best-effort: audit failures never break the primary operation.
        """
        record = AuditRecord(
            id=new_id("aud"),
            at=utcnow(),
            actor=actor,
            action=action,
            target_type=target_type,
            target_id=target_id,
            details=dict(details or {}),
            tenant=tenant,
        )
        append = getattr(self.persistence, "append_audit", None)
        if append is None:
            return
        try:
            await append(record)
        except Exception:
            logger.debug("audit record write failed for %s/%s", target_type, target_id, exc_info=True)

    async def list_audit(self, *, limit: int = 50, offset: int = 0, **filters: Any) -> Page:
        return await self.persistence.list_audit(limit=limit, offset=offset, **filters)

    async def _create_schedule_named(
        self, task: str | TaskDefinition | Callable[..., Any], spec: ScheduleSpec
    ) -> Schedule:
        await self._ensure_started()
        definition = self.registry.resolve(task)
        return await self._create_schedule(definition.name, spec)

    async def _create_schedule(
        self, task_name: str, spec: ScheduleSpec, *, invocation: TaskInvocation | None = None
    ) -> Schedule:
        self._check_payload(task_name, spec.args, spec.kwargs)
        invocation_id = invocation.id if invocation is not None else None
        now = await self.persistence.now()
        record = self._build_schedule_record(task_name, spec, now=now, invocation_id=invocation_id)
        if invocation is None:
            await self.persistence.save_schedule(record)
        elif _saves_run_with_schedule(self.persistence):
            await self.persistence.save_scheduled_invocation(invocation, record)
        else:
            await self.persistence.save_invocation(invocation)
            await self.persistence.save_schedule(record)
        self._note_schedule_saved(record)
        return Schedule(self, record)

    def _build_schedule_record(
        self,
        task_name: str,
        spec: ScheduleSpec,
        *,
        now: datetime,
        invocation_id: str | None = None,
    ) -> ScheduleRecord:
        timezone = spec.timezone or self.config.timezone
        trigger = build_trigger(spec.trigger, default_timezone=timezone)  # validates
        anchor = spec.start_at or now
        initial = trigger.next_fire_time(
            after=max(to_utc(now), to_utc(anchor)),
            anchor=to_utc(anchor),
            last_fire=None,
        )
        if invocation_id is not None and isinstance(trigger, OnceTrigger):
            # Its run is stored with it, so the fire is owed even if run_at has
            # passed, before the call or while saving.
            initial = to_utc(trigger.run_at)
        if initial is None and isinstance(trigger, CronTrigger) and not trigger.whole_minutes:
            raise ValueError(f"cron expression {trigger.expression!r} has no run left")
        queue_name = spec.queue or self.router.route(task_name, definition=self.registry.get_or_none(task_name))
        return ScheduleRecord(
            id=new_id("sch"),
            task_name=task_name,
            trigger=trigger_to_spec(trigger, timezone=timezone),
            timezone=timezone,
            status=ScheduleStatus.ACTIVE,
            misfire_policy=spec.misfire_policy,
            args=tuple(spec.args),
            kwargs=dict(spec.kwargs),
            queue=queue_name,
            priority=spec.priority,
            max_runs=spec.max_runs,
            start_at=to_utc(spec.start_at) if spec.start_at else None,
            end_at=to_utc(spec.end_at) if spec.end_at else None,
            next_run_at=initial,
            run_count=0,
            created_at=now,
            correlation_id=spec.correlation_id,
            tenant=getattr(spec, "tenant", None),
            overlap_policy=getattr(spec, "overlap_policy", "allow"),
            tags=tuple(spec.tags),
            description=spec.description,
            options={**(spec.options or {}), **({"invocation_id": invocation_id} if invocation_id else {})},
        )

    # -- @schedule() declarations -------------------------------------------
    async def _sync_declared_schedules(self) -> None:
        """Give every ``@schedule()`` declaration exactly one stored schedule."""
        if not self._declared_schedules:
            return
        stored: dict[str, dict[str, ScheduleRecord]] = {}
        try:
            page = await self.persistence.list_schedules(limit=_ALL_SCHEDULES)
        except Exception:
            logger.exception("failed to read schedules; @schedule() declarations were not applied")
            return
        for record in page.items:
            stored.setdefault(record.task_name, {})[record.id] = dataclasses.replace(record)
        for task_name, specs in self._declared_schedules.items():
            try:
                await self._sync_task_declarations(task_name, specs, stored.get(task_name, {}))
            except Exception:
                logger.exception("failed to apply the @schedule() declarations of %s", task_name)

    async def _sync_task_declarations(
        self, task_name: str, specs: Sequence[ScheduleSpec], records: dict[str, ScheduleRecord]
    ) -> None:
        now = await self.persistence.now()
        declarations = self._resolve_declarations(task_name, specs, now)
        # Losing a write means another scheduler or the engine changed that
        # record: read it again and plan anew from what is stored now.
        for _attempt in range(_DECLARATION_ATTEMPTS):
            plan = plan_declarations(declarations, list(records.values()))
            lost = await self._apply_declaration_plan(plan, records, now)
            if lost is None:
                self._report_declaration_plan(task_name, plan)
                return
            fresh = await self.persistence.get_schedule(lost)
            if fresh is None:
                records.pop(lost, None)
            else:
                records[lost] = dataclasses.replace(fresh)
        logger.error(
            "gave up applying the @schedule() declarations of %s: its schedules kept changing",
            task_name,
        )

    def _resolve_declarations(
        self, task_name: str, specs: Sequence[ScheduleSpec], now: datetime
    ) -> list[Declaration]:
        declarations: list[Declaration] = []
        for spec in specs:
            try:
                record = self._build_schedule_record(task_name, spec, now=now)
                old_trigger = None
                if spec.trigger_of_0_3 is not None:
                    old_trigger = trigger_to_spec(
                        build_trigger(spec.trigger_of_0_3, default_timezone=record.timezone),
                        timezone=record.timezone,
                    )
            except Exception:
                logger.exception("invalid @schedule() declaration on %s", task_name)
                continue
            declaration = Declaration(
                key=spec.key,
                slot=len(declarations),
                record=record,
                trigger_of_0_3=old_trigger,
            )
            if spec.key is None and any(
                d.key is None and d.content == declaration.content for d in declarations
            ):
                logger.warning(
                    "%s has two identical @schedule() declarations; they share one schedule "
                    "(give them different key= values to keep both)",
                    task_name,
                )
                continue
            declarations.append(declaration)
        return declarations

    async def _apply_declaration_plan(
        self, plan: Plan, records: dict[str, ScheduleRecord], now: datetime
    ) -> str | None:
        """Write *plan*; returns the id of the first record that had changed."""
        for declaration, record in (*plan.matched, *plan.adopted):
            update = apply_declaration(declaration, record, now=now)
            if update is None:
                continue
            updated, changed = update
            if not await self._compare_and_save(updated, expected_revision=record.revision):
                return record.id
            records[updated.id] = updated
            adopted = marker_of(record) is None
            if adopted and changed:
                logger.warning(
                    "schedule %s of %s now runs in the timezones that its @schedule() composite "
                    "trigger declares, which 0.3.0 had stored as UTC. Next run: %s",
                    updated.id,
                    updated.task_name,
                    updated.next_run_at,
                )
            elif adopted:
                logger.info(
                    "schedule %s of %s now belongs to its @schedule() declaration",
                    updated.id,
                    updated.task_name,
                )
            elif changed:
                logger.info(
                    "schedule %s of %s (%s) updated from its @schedule() declaration: %s",
                    updated.id,
                    updated.task_name,
                    updated.status.value,
                    ", ".join(changed),
                )
            if adopted:
                await self._audit("schedule.adopt", "schedule", updated.id, actor="scheduler")
            if changed:
                await self._audit(
                    "schedule.declaration_changed",
                    "schedule",
                    updated.id,
                    actor="scheduler",
                    details={"fields": changed},
                )
        for record in plan.removed:
            marker = marker_of(record) or {}
            if marker.get("removed"):
                continue
            options = {**record.options, MARKER: {**marker, "removed": True}}
            updated = dataclasses.replace(record, options=options)
            if not await self._compare_and_save(updated, expected_revision=record.revision):
                return record.id
            records[updated.id] = updated
        for declaration in plan.missing:
            created = declaration.new_record(set(records))
            if not await self._compare_and_save(created, expected_revision=None):
                return created.id
            records[created.id] = created
        return None

    async def _compare_and_save(
        self, record: ScheduleRecord, *, expected_revision: int | None
    ) -> bool:
        save = getattr(self.persistence, "compare_and_save_schedule", None)
        if save is not None:
            return bool(await save(record, expected_revision=expected_revision))
        # Third-party backend without the method: not atomic, but the derived
        # ids still keep concurrent creations on one record.
        existing = await self.persistence.get_schedule(record.id)
        if (existing.revision if existing is not None else None) != expected_revision:
            return False
        await self.persistence.save_schedule(record)
        return True

    def _report_declaration_plan(self, task_name: str, plan: Plan) -> None:
        for declaration, records in plan.held:
            if plan.is_guess(declaration):
                logger.warning(
                    "a @schedule() of %s with a composite trigger was not applied. 0.3.0 stored "
                    "its timezone as UTC, so these stored schedules may be it, and they still "
                    "run in UTC: %s. %s with `taskflow schedule delete <id> --yes` or "
                    "Scheduler.delete_schedule(), and restart",
                    task_name,
                    _describe_schedules(records),
                    "Delete all of them"
                    if plan.is_shared(declaration)
                    else "Keep one that has the settings of the declaration and delete the "
                    "others, or delete all of them,",
                )
                continue
            logger.warning(
                "a @schedule() on %s was not applied: %d stored schedules may already be it, "
                "possibly copies left by an earlier version: %s. Keep one, delete the others "
                "and restart; see 'Copies left by earlier versions' in docs/guides/scheduling.md",
                task_name,
                len(records),
                _describe_schedules(records),
            )
        for _declaration, records in plan.copies:
            logger.warning(
                "%s has %d more schedules with the same trigger as one of its @schedule() "
                "declarations, possibly copies left by an earlier version: %s. Delete those "
                "you did not create yourself",
                task_name,
                len(records),
                _describe_schedules(records),
            )
        leftover = [r for r in plan.removed if r.status is not ScheduleStatus.COMPLETED]
        if leftover:
            logger.warning(
                "%s no longer declares these schedules, which stay in the store as they are: %s. "
                "Delete them if they are not needed",
                task_name,
                _describe_schedules(leftover),
            )

    # ------------------------------------------------------------------ #
    # Internal dispatch plumbing (engine + retries)
    # ------------------------------------------------------------------ #
    async def _submit(self, invocation: TaskInvocation, message: TaskMessage) -> None:
        """Serialize, persist and dispatch a new invocation."""
        self._encode_payload(invocation, message)
        self._check_payload_size(invocation.task_name, len(message.payload))
        await self._dispatch_or_outbox(invocation, message)
        self.metrics.incr("taskflow_tasks_enqueued")

    async def _submit_fire(self, invocation: TaskInvocation, message: TaskMessage) -> None:
        """Dispatch one schedule fire (engine entry).

        A fire over the payload limit becomes a FAILED run. Raising would
        leave the schedule due, to fail again on every claim with nothing but
        a log line to show for it.
        """
        self._encode_payload(invocation, message)
        # No schedule_id: ``schedule_once`` created (and accepted) this
        # invocation earlier, so a limit lowered since does not apply.
        if invocation.schedule_id is not None:
            try:
                self._check_payload_size(invocation.task_name, len(message.payload))
            except PayloadTooLargeError as exc:
                await self._record_refused_fire(invocation, exc)
                return
        elif self._transition_effects:
            # Never save it whole: that would undo a cancel since it was read.
            queued = await self.persistence.transition_invocation(
                invocation.id,
                to_status=TaskState.QUEUED,
                expected_from=frozenset({TaskState.SCHEDULED, TaskState.QUEUED}),
                scheduled_at=invocation.scheduled_at,
                dispatch=message if self._uses_outbox_dispatch() else None,
            )
            if queued is None:
                logger.info("one-shot run %s was cancelled as it fired", invocation.id)
                return
            if not self._uses_outbox_dispatch():
                await self.dispatcher.enqueue_message(message)
            self.metrics.incr("taskflow_tasks_enqueued")
            return
        await self._dispatch_or_outbox(invocation, message)
        self.metrics.incr("taskflow_tasks_enqueued")

    async def _record_refused_fire(
        self, invocation: TaskInvocation, exc: PayloadTooLargeError
    ) -> None:
        error = f"{type(exc).__name__}: {exc}"
        logger.error("schedule %s: run refused: %s", invocation.schedule_id, exc)
        await self.persistence.save_invocation(
            invocation.copy_with(
                status=TaskState.FAILED,
                finished_at=utcnow(),
                last_error=error,
                headers={**invocation.headers, Headers.PAYLOAD_REFUSED: "1"},
            )
        )
        self.events.emit(
            _event(
                "TaskFailed",
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                error=error,
                exc_type=type(exc).__name__,
            )
        )

    async def _submit_retry(
        self,
        invocation: TaskInvocation,
        message: TaskMessage,
        *,
        owner: ExecutionClaim | None,
        on_submitted: Callable[[], Awaitable[None]],
    ) -> None:
        """Requeue a retrying invocation (worker path).

        Never writes the whole record, which could undo a concurrent cancel. A
        task cancelled meanwhile stays cancelled: its retry message, if there is
        one, is acked without executing. Awaits *on_submitted* once the message
        is safe. Raises :class:`LeaseLostError` if another worker took over.
        """
        await self._ensure_started()
        changes: dict[str, Any] = {
            "to_status": TaskState.QUEUED,
            "expected_from": frozenset({TaskState.RETRYING}),
            "next_retry_at": message.ready_at,
        }
        if self._transition_effects and self._uses_outbox_dispatch():
            if owner is not None:
                changes["owner"] = owner
            requeued = await self.persistence.transition_invocation(
                invocation.id, **changes, dispatch=message
            )
            if requeued is None:
                current = await self.persistence.get_invocation(invocation.id)
                if current is None or current.status is not TaskState.CANCELLED:
                    raise LeaseLostError(f"invocation {invocation.id} was taken over")
            await on_submitted()
        else:
            if not self._transition_effects:  # third-party backend: also stores the new headers
                await self.persistence.save_invocation(invocation)
            await self.dispatcher.enqueue_message(message)
            await on_submitted()
            requeued = await self.persistence.transition_invocation(invocation.id, **changes)
        if requeued is None:
            return
        self.events.emit(
            _event(
                "TaskEnqueued",
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                queue=invocation.queue,
            )
        )

    @property
    def _transition_effects(self) -> bool:
        return bool(getattr(self.persistence.capabilities(), "transition_effects", False))

    def _uses_outbox_dispatch(self) -> bool:
        """Whether engine dispatches go through the transactional outbox.

        Backend capabilities are fixed for a Scheduler's lifetime, so the
        answer is cached instead of rebuilding the capabilities object on
        every fire.
        """
        cached = self._outbox_dispatch
        if cached is None:
            cached = bool(self.config.engine_enabled and self.dispatcher.uses_outbox)
            self._outbox_dispatch = cached
        return cached

    async def _dispatch_or_outbox(self, invocation: TaskInvocation, message: TaskMessage) -> None:
        if self._uses_outbox_dispatch():
            await self.persistence.save_invocation(invocation, dispatch=message)
        else:
            await self.persistence.save_invocation(invocation)
            await self.dispatcher.enqueue_message(message)

    def _build_message(self, invocation: TaskInvocation, delay: float | None) -> TaskMessage:
        headers: dict[str, str] = {Headers.SCHEMA_VERSION: "1"}
        if invocation.correlation_id:
            headers[Headers.CORRELATION_ID] = invocation.correlation_id
        if invocation.tenant:
            headers[Headers.TENANT] = invocation.tenant
        if invocation.workflow_id:
            headers[Headers.WORKFLOW_ID] = invocation.workflow_id
        if invocation.parent_task_id:
            headers[Headers.PARENT_TASK_ID] = invocation.parent_task_id
        if self.tracing is not None:
            self.tracing.inject(headers)
        return TaskMessage(
            id=new_id("msg"),
            invocation_id=invocation.id,
            task_name=invocation.task_name,
            queue=invocation.queue,
            priority=invocation.priority,
            attempt=0,
            headers=headers,
            ready_at=utcnow() + _seconds(delay) if delay else None,
            created_at=utcnow(),
        )

    def _encode_payload(self, invocation: TaskInvocation, message: TaskMessage) -> None:
        message.payload, message.format = self._serialize_arguments(
            invocation.task_name, invocation.args, invocation.kwargs
        )

    def _serialize_arguments(
        self, task_name: str, args: Sequence[Any], kwargs: Mapping[str, Any]
    ) -> tuple[bytes, str]:
        definition = self.registry.get_or_none(task_name)
        serializer = self.serializers.get(definition.serializer if definition else None)
        payload = serializer.serialize({"args": list(args), "kwargs": dict(kwargs)})
        return payload, serializer.name

    def _payload_size(
        self, task_name: str, args: Sequence[Any], kwargs: Mapping[str, Any]
    ) -> int | None:
        """Serialized size of the arguments; ``None`` when they cannot be encoded.

        In-memory backends accept such arguments and durable ones reject them
        when saving, so the limit has nothing to say about them.
        """
        try:
            return len(self._serialize_arguments(task_name, args, kwargs)[0])
        except SerializationError:
            return None

    def _check_payload(
        self, task_name: str, args: Sequence[Any], kwargs: Mapping[str, Any]
    ) -> None:
        """Raise ``PayloadTooLargeError`` when new work exceeds ``payload_max_bytes``."""
        size = self._payload_size(task_name, args, kwargs)
        if size is not None:
            self._check_payload_size(task_name, size)

    def _check_payload_size(self, task_name: str, size: int) -> None:
        if size > self.config.payload_max_bytes:
            raise PayloadTooLargeError(
                f"serialized task payload for {task_name} is {size} bytes, "
                f"exceeding payload_max_bytes={self.config.payload_max_bytes}"
            )

    def _idempotency_key(self, definition: TaskDefinition, key: str) -> str:
        scope = definition.tenant or "global"
        return f"taskflow:idem:{scope}:{definition.name}:{key}"

    # ------------------------------------------------------------------ #
    # Handles (TaskHandle operations)
    # ------------------------------------------------------------------ #
    def task_handle(self, task_id: str) -> TaskHandle:
        """Reattach a handle to an existing invocation id."""
        return TaskHandle(id=task_id, _ops=self)

    async def handle_status(self, invocation_id: str) -> TaskState:
        invocation = await self.persistence.get_invocation(invocation_id)
        if invocation is None:
            raise TaskNotFoundError(invocation_id)
        return invocation.status

    async def handle_info(self, invocation_id: str) -> dict[str, Any] | None:
        invocation = await self.persistence.get_invocation(invocation_id)
        if invocation is None:
            return None
        return {
            "id": invocation.id,
            "task_name": invocation.task_name,
            "queue": invocation.queue,
            "status": invocation.status.value,
            "created_at": _iso(invocation.created_at),
            "scheduled_at": _iso(invocation.scheduled_at),
            "started_at": _iso(invocation.started_at),
            "finished_at": _iso(invocation.finished_at),
            "attempts": invocation.attempts,
            "worker_id": invocation.worker_id,
            "correlation_id": invocation.correlation_id,
            "tenant": invocation.tenant,
            "workflow_id": invocation.workflow_id,
            "last_error": invocation.last_error,
            "arguments_error": invocation.arguments_error,
        }

    async def handle_wait(self, invocation_id: str, timeout: float | None) -> TaskState:
        deadline = None
        if timeout is not None:
            deadline = asyncio.get_running_loop().time() + timeout
        while True:
            status = await self.handle_status(invocation_id)
            if status in (TaskState.SUCCEEDED, TaskState.CANCELLED, TaskState.FAILED, TaskState.TIMED_OUT):
                return status
            if deadline is not None:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise TimeoutError(f"task {invocation_id} did not finish within the timeout")
                await asyncio.sleep(min(self.config.result_poll_interval, remaining))
            else:
                await asyncio.sleep(self.config.result_poll_interval)

    async def handle_result(self, invocation_id: str, timeout: float | None) -> Any:
        from taskflow.exceptions import TaskCancelledError, TaskExecutionError, TaskTimeoutError

        clock = asyncio.get_running_loop().time
        deadline = None if timeout is None else clock() + timeout
        give_up: float | None = None
        while True:
            record = await self.results.get_result(invocation_id)
            if record is not None:
                return self._unpack_result(record)
            invocation = await self.persistence.get_invocation(invocation_id)
            if invocation is not None and invocation.status in _UNSUCCESSFUL:
                # Workers store the error just after the status, so give it a
                # moment before settling for the summary on the record.
                if give_up is None:
                    ran = invocation.started_at is not None
                    give_up = clock() + (_RESULT_GRACE_SECONDS if ran else 0.0)
                if clock() >= give_up or (deadline is not None and clock() >= deadline):
                    if invocation.status is TaskState.CANCELLED:
                        raise TaskCancelledError(f"task {invocation.task_name} was cancelled")
                    message = invocation.last_error or f"task {invocation.task_name} failed"
                    if invocation.status is TaskState.TIMED_OUT:
                        raise TaskTimeoutError(message)
                    raise TaskExecutionError(message, exc_type_name="TaskExecutionError")
            if deadline is not None:
                remaining = deadline - clock()
                if remaining <= 0:
                    raise TimeoutError(f"result for task {invocation_id} not available within the timeout")
                await asyncio.sleep(min(self.config.result_poll_interval, remaining))
            else:
                await asyncio.sleep(self.config.result_poll_interval)

    def _unpack_result(self, record: ResultRecord) -> Any:
        from taskflow.exceptions import TaskCancelledError, TaskExecutionError, TaskTimeoutError

        serializer = self.serializers.get(record.format)
        value = serializer.deserialize(record.payload)
        if record.result_type == "return":
            return value
        if record.result_type == "cancelled":
            raise TaskCancelledError("task was cancelled")
        if record.result_type == "timeout":
            raise TaskTimeoutError(str(value.get("error", "task timed out")) if isinstance(value, dict) else "task timed out")
        # exception
        if isinstance(value, dict):
            raise TaskExecutionError(
                value.get("error", "task failed"),
                exc_type_name=str(value.get("exc_type", "Exception")),
                traceback=str(value.get("traceback", "")),
            )
        raise TaskExecutionError(str(value))

    async def handle_cancel(self, invocation_id: str, *, actor: str = "api") -> bool:
        """Cancel an invocation that has not started, or stop one running here.

        Returns ``True`` if it is now ``CANCELLED``, or if its running attempt
        was asked to stop. Only the process that runs an attempt can ask it:
        ``False`` means that it runs in another process, is just finishing, or
        has already finished, and that nothing was changed.
        """
        await self._ensure_started()
        invocation = await self.persistence.get_invocation(invocation_id)
        if invocation is None:
            raise TaskNotFoundError(invocation_id)
        if invocation.is_terminal() or invocation.status in (TaskState.FAILED, TaskState.TIMED_OUT):
            return False
        cancelled = await self.persistence.transition_invocation(
            invocation_id,
            to_status=TaskState.CANCELLED,
            expected_from=frozenset(
                {
                    TaskState.PENDING,
                    TaskState.SCHEDULED,
                    TaskState.QUEUED,
                    TaskState.CLAIMED,  # its worker cannot move it to RUNNING anymore
                    TaskState.RETRYING,
                }
            ),
        )
        if cancelled is not None:
            self.metrics.incr("taskflow_tasks_cancelled")
            self.events.emit(
                _event("TaskCancelled", invocation_id=invocation_id, task_name=invocation.task_name)
            )
            await self._audit(
                "task.cancel",
                "invocation",
                invocation_id,
                actor=actor,
                tenant=invocation.tenant,
            )
            if invocation.workflow_id:
                await self._advance_workflow(invocation.workflow_id)
            return True
        # Running: cooperative cancellation of the active execution. The history
        # starts with the oldest attempt, and only the newest ones can be active.
        history = await self.persistence.get_execution_history(invocation_id, limit=5)
        if history.total > 5:
            history = await self.persistence.get_execution_history(
                invocation_id, limit=5, offset=history.total - 5
            )
        for execution in history.items:
            if getattr(execution, "status", None) is not None and execution.status.value == "running":
                if await self.executor.cancel_execution(execution.id):
                    return True
        return False

    # ------------------------------------------------------------------ #
    # Administrative inspection (PRD 32)
    # ------------------------------------------------------------------ #
    async def list_tasks(
        self,
        *,
        status: TaskState | str | None = None,
        task_name: str | None = None,
        queue: str | None = None,
        worker_id: str | None = None,
        tenant: str | None = None,
        correlation_id: str | None = None,
        tags: Sequence[str] = (),
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Page:
        if isinstance(status, str):
            status = TaskState(status)
        filter = InvocationFilter(
            status=status,
            task_name=task_name,
            queue=queue,
            worker_id=worker_id,
            tenant=tenant,
            correlation_id=correlation_id,
            tags=tuple(tags),
            since=to_utc(since) if since else None,
            until=to_utc(until) if until else None,
        )
        return await self.persistence.list_invocations(filter, limit=limit, offset=offset)

    async def get_task(self, task_id: str) -> TaskInvocation:
        invocation = await self.persistence.get_invocation(task_id)
        if invocation is None:
            raise TaskNotFoundError(task_id)
        return invocation

    async def get_execution_history(self, task_id: str, *, limit: int = 50, offset: int = 0) -> Page:
        return await self.persistence.get_execution_history(task_id, limit=limit, offset=offset)

    async def retry_task(self, task_id: str, *, actor: str = "api") -> TaskHandle:
        """Manual retry: reset a FAILED/TIMED_OUT invocation to QUEUED (audited)."""
        await self._ensure_started()
        invocation = await self.get_task(task_id)
        if invocation.status not in (TaskState.FAILED, TaskState.TIMED_OUT):
            raise ConfigurationError(
                f"task {task_id} is in state {invocation.status.value}; only failed/timed-out tasks can be retried"
            )
        if Headers.PAYLOAD_REFUSED in invocation.headers:
            # Never accepted, so the limit still applies; once it passes, the
            # run is accepted work like any other.
            self._check_payload(invocation.task_name, invocation.args, invocation.kwargs)
            headers = dict(invocation.headers)
            del headers[Headers.PAYLOAD_REFUSED]
            await self.persistence.save_invocation(invocation.copy_with(headers=headers))
        updated = await self.persistence.transition_invocation(
            task_id,
            to_status=TaskState.QUEUED,
            expected_from=frozenset({TaskState.FAILED, TaskState.TIMED_OUT}),
            attempts=0,
            finished_at=None,
            worker_id=None,
        )
        if updated is None:
            raise ConfigurationError(f"task {task_id} changed state concurrently")
        # Discard the stale failure record so handle.result() waits for the retry.
        await self.results.delete_result(task_id)
        try:
            message = self._build_message(updated, None)
            self._encode_payload(updated, message)  # accepted earlier: no size check
            await self.dispatcher.enqueue_message(message)
        except Exception:
            # QUEUED without a message would never run and could not be retried.
            await self.persistence.transition_invocation(
                task_id,
                to_status=invocation.status,
                expected_from=frozenset({TaskState.QUEUED}),
                attempts=invocation.attempts,
                finished_at=invocation.finished_at,
            )
            raise
        await self._audit(
            "task.retry",
            "invocation",
            task_id,
            actor=actor,
            tenant=invocation.tenant,
        )
        return TaskHandle(id=task_id, _ops=self)

    async def list_workers(self, *, limit: int = 100, offset: int = 0) -> Page:
        return await self.persistence.list_workers(limit=limit, offset=offset)

    async def get_worker(self, worker_id: str) -> WorkerRecord | None:
        page = await self.persistence.list_workers(limit=500)
        for worker in page.items:
            if worker.id == worker_id:
                return worker
        return None

    async def list_queues(self) -> list[str]:
        names = {self.config.default_queue}
        names.update(rule.queue for rule in self.router._rules)
        for definition in self.registry:
            names.add(self.router.route(definition.name, definition=definition))
        return sorted(names)

    async def get_queue_stats(self, queue_name: str) -> Any:
        return await self.queue.stats(queue_name)

    async def list_dead_letters(
        self, *, limit: int = 50, offset: int = 0, archived: bool | None = False
    ) -> Page:
        list_method = getattr(self.persistence, "list_dead_letters", None)
        if list_method is None:
            return Page(items=[], total=0, offset=0, limit=limit)
        return await list_method(limit=limit, offset=offset, archived=archived)

    async def get_dead_letter(self, dead_letter_id: str) -> Any:
        getter = getattr(self.persistence, "get_dead_letter", None)
        if getter is None:
            return None
        return await getter(dead_letter_id)

    async def retry_dead_letter(
        self,
        dead_letter_id: str,
        *,
        kwargs_override: Mapping[str, Any] | None = None,
        actor: str = "api",
    ) -> TaskHandle | None:
        """Resolve a dead letter and re-enqueue its invocation (audited).

        ``kwargs_override`` replaces named arguments before the retry — used
        to fix the failure cause (e.g. corrected payload, refreshed token).
        An override that grows the payload past ``payload_max_bytes`` raises
        ``PayloadTooLargeError`` and leaves the dead letter as it was.
        """
        target = await self.get_dead_letter(dead_letter_id)
        if target is None:
            return None
        if kwargs_override:
            invocation = await self.persistence.get_invocation(target.invocation_id)
            if invocation is not None:
                merged = {**invocation.kwargs, **dict(kwargs_override)}
                size = self._payload_size(invocation.task_name, invocation.args, merged)
                accepted = self._payload_size(
                    invocation.task_name, invocation.args, invocation.kwargs
                )
                if size is not None and size > (accepted or 0):
                    self._check_payload_size(invocation.task_name, size)
                await self.persistence.save_invocation(invocation.copy_with(kwargs=merged))
        handle = await self.retry_task(target.invocation_id, actor=actor)
        await self.persistence.resolve_dead_letter(dead_letter_id, now=utcnow())
        await self._audit(
            "deadletter.retry",
            "dead_letter",
            dead_letter_id,
            actor=actor,
            details={"invocation_id": target.invocation_id, "kwargs_override": sorted(kwargs_override or {})},
        )
        return handle

    async def archive_dead_letter(self, dead_letter_id: str, *, actor: str = "api") -> bool:
        archived = await self.persistence.archive_dead_letter(dead_letter_id, now=utcnow())
        if archived:
            await self._audit("deadletter.archive", "dead_letter", dead_letter_id, actor=actor)
        return archived

    async def discard_dead_letter(self, dead_letter_id: str, *, actor: str = "api") -> bool:
        discarded = await self.persistence.discard_dead_letter(dead_letter_id)
        if discarded:
            await self._audit("deadletter.discard", "dead_letter", dead_letter_id, actor=actor)
        return discarded

    async def bulk_retry_dead_letters(
        self, *, limit: int = 100, actor: str = "api"
    ) -> BulkRetryResult:
        """Retry the runs of up to *limit* open dead letters, newest first.

        Returns the ids of the retried dead letters. One that cannot be retried
        does not stop the others: it stays open, and ``failed`` on the returned
        list maps its id to the reason. A run with several open dead letters is
        retried once, for the newest; that resolves the others too.
        """
        runs: dict[str, list[str]] = {}
        offset = 0
        while True:
            page = await self.list_dead_letters(limit=_DEAD_LETTER_PAGE, offset=offset)
            for record in page.items:
                if not record.resolved:
                    runs.setdefault(record.invocation_id, []).append(record.id)
            offset += len(page.items)
            if not page.items or offset >= page.total:
                break

        result = BulkRetryResult()
        attempts = 0
        for newest, *older in runs.values():
            if attempts >= limit:
                break
            entry = newest
            try:
                current = await self.get_dead_letter(newest)
                if current is None or current.resolved:
                    continue  # someone else handled it since it was listed
                if await self.retry_dead_letter(newest, actor=actor) is None:
                    continue
                result.append(newest)
                attempts += 1
                for entry in older:
                    await self.persistence.resolve_dead_letter(entry, now=utcnow())
            except (NotFoundError, ConfigurationError) as exc:
                # Nothing to retry (run gone or no longer failed): does not use
                # up the limit, or such entries would hide the ones behind them.
                result.failed[entry] = f"{type(exc).__name__}: {exc}"
            except Exception as exc:
                attempts += 1
                result.failed[entry] = f"{type(exc).__name__}: {exc}"
                logger.warning("could not retry dead letter %s", entry, exc_info=True)
        if result.failed:
            logger.warning("%d dead letter(s) could not be retried", len(result.failed))
        return result

    def shown_dead_letter_arguments(
        self, record: Any
    ) -> tuple[list[Any] | None, dict[str, Any] | None]:
        """The arguments of a dead letter with the sensitive ones as ``***``.

        ``None`` for arguments that were not stored.
        """
        args = json.loads(record.args_json) if record.args_json else None
        kwargs = json.loads(record.kwargs_json) if record.kwargs_json else None
        definition = self.registry.get_or_none(record.task_name)
        shown_args, shown_kwargs = redact_arguments(definition, args or [], kwargs or {})
        return None if args is None else shown_args, None if kwargs is None else shown_kwargs

    async def export_dead_letters(self, *, include_archived: bool = True) -> list[dict[str, Any]]:
        """Serializable dead-letter dump (inspection/export, PRD 8.4).

        Sensitive arguments show as ``***``, and all arguments of a task that is
        not registered here. ``list_dead_letters`` returns them as stored.
        """
        page = await self.list_dead_letters(archived=None if include_archived else False, limit=10_000)
        out: list[dict[str, Any]] = []
        for record in page.items:
            args, kwargs = self.shown_dead_letter_arguments(record)
            out.append(
                {
                    "id": record.id,
                    "invocation_id": record.invocation_id,
                    "task_name": record.task_name,
                    "queue": record.queue,
                    "error": record.error,
                    "exc_type": record.exc_type,
                    "attempts": record.attempts,
                    "classification": record.classification,
                    "created_at": record.created_at.isoformat() if record.created_at else None,
                    "resolved": record.resolved,
                    "archived": record.archived,
                    "tenant": record.tenant,
                    "args": args,
                    "kwargs": kwargs,
                }
            )
        return out

    # ------------------------------------------------------------------ #
    # Autoscaling signals (PRD 10.3) and diagnostics (PRD 14.5)
    # ------------------------------------------------------------------ #
    async def autoscaling_snapshot(self) -> dict[str, Any]:
        """Infrastructure-neutral autoscaling signals.

        Exposes queue depth, oldest-message age (``None`` unless the queue
        backend measures it; no built-in one does), pending/active/failed
        invocation counts and worker utilization — consumable by any
        autoscaler without coupling taskflow to one (PRD 10.3).
        """
        await self._ensure_started()
        queues = await self.list_queues()
        queue_stats: dict[str, Any] = {}
        for queue_name in queues:
            try:
                stats = await self.queue.stats(queue_name)
                queue_stats[queue_name] = {
                    "depth": getattr(stats, "depth", None),
                    "oldest_message_age": getattr(stats, "oldest_message_age", None),
                }
            except Exception:
                queue_stats[queue_name] = {"depth": None, "oldest_message_age": None}
        counts = await self.persistence.count_by_status(
            (
                TaskState.PENDING,
                TaskState.SCHEDULED,
                TaskState.QUEUED,
                TaskState.CLAIMED,
                TaskState.RUNNING,
                TaskState.RETRYING,
                TaskState.SUCCEEDED,
                TaskState.FAILED,
                TaskState.TIMED_OUT,
            )
        )
        workers_page = await self.persistence.list_workers(limit=500)
        workers = [
            {
                "id": w.id,
                "status": w.status,
                "concurrency": w.concurrency,
                "last_heartbeat": w.last_heartbeat.isoformat() if w.last_heartbeat else None,
            }
            for w in workers_page.items
        ]
        active_workers = [w for w in workers if w["status"] in ("running", "ready")]
        unsent_outbox = None
        counter = getattr(self.persistence, "count_unsent_outbox", None)
        if counter is not None:
            try:
                unsent_outbox = await counter()
            except Exception:
                unsent_outbox = None
        return {
            "queues": queue_stats,
            "invocations": counts,
            "active_workers": len(active_workers),
            "total_workers": len(workers),
            "worker_capacity": sum(w["concurrency"] for w in active_workers),
            "outbox_backlog": unsent_outbox,
            "generated_at": (await self.persistence.now()).isoformat(),
        }

    async def diagnostics(self) -> dict[str, Any]:
        """Find stalled tasks, expired leases, unpublished outbox records,
        unhealthy workers and queue backlogs (PRD 14.5).

        Read-only: diagnostics never mutate state; use the recovery helpers
        for repair.
        """
        await self._ensure_started()
        now = await self.persistence.now()
        report: dict[str, Any] = {"generated_at": now.isoformat()}

        stalled: list[dict[str, Any]] = []
        for status in (TaskState.CLAIMED, TaskState.RUNNING):
            page = await self.persistence.list_invocations(
                InvocationFilter(status=status), limit=200
            )
            for invocation in page.items:
                history = await self.persistence.get_execution_history(invocation.id, limit=1)
                lease_ok = any(
                    getattr(e, "lease_expires_at", None) and e.lease_expires_at > now
                    for e in history.items
                )
                if not lease_ok:
                    stalled.append(
                        {
                            "invocation_id": invocation.id,
                            "task_name": invocation.task_name,
                            "status": invocation.status.value,
                            "worker_id": invocation.worker_id,
                        }
                    )
        report["stalled_invocations"] = stalled

        counter = getattr(self.persistence, "count_unsent_outbox", None)
        report["outbox_unpublished"] = await counter() if counter else None

        unhealthy = await self.persistence.find_lost_workers(
            heartbeat_timeout=self.config.worker_heartbeat_timeout, now=now
        )
        report["unhealthy_workers"] = [
            {"id": w.id, "last_heartbeat": w.last_heartbeat.isoformat() if w.last_heartbeat else None}
            for w in unhealthy
        ]

        queues = await self.list_queues()
        backlogs: dict[str, int | None] = {}
        for queue_name in queues:
            try:
                stats = await self.queue.stats(queue_name)
                backlogs[queue_name] = getattr(stats, "depth", None)
            except Exception:
                backlogs[queue_name] = None
        report["queue_backlogs"] = backlogs

        breaker_snapshot = self.circuit_breakers.snapshot() if hasattr(self, "circuit_breakers") else {}
        open_breakers = [name for name, info in breaker_snapshot.items() if info["state"] == "open"]
        report["open_circuit_breakers"] = open_breakers
        return report

    async def get_engine_stats(self) -> dict[str, Any] | None:
        """Scheduler engine counters, skip reasons and tick timing (None if off)."""
        if self._engine is None:
            return None
        return self._engine.snapshot()

    # ------------------------------------------------------------------ #
    # Workflows
    # ------------------------------------------------------------------ #
    async def run_workflow(self, workflow: Workflow, **inputs: Any) -> WorkflowHandle:
        """Start a workflow execution.

        Entry steps without explicit arguments receive *inputs* as their
        positional arguments; downstream steps without arguments receive the
        previous successful step's return value (documented chaining rule).
        The workflow's ``version`` is recorded on the execution (WF-008).
        """
        await self._ensure_started()
        return await self._workflows.start(workflow, **inputs)

    async def get_workflow(self, workflow_id: str) -> dict[str, Any] | None:
        return await self.persistence.get_workflow_state(workflow_id)

    async def cancel_workflow(self, workflow_id: str) -> bool:
        return await self._workflows.cancel(workflow_id)

    async def retry_workflow(self, workflow_id: str, *, actor: str = "api") -> bool:
        """Retry failed workflow nodes without re-running succeeded ones (WF-004).

        Raises :class:`ConfigurationError` when ``retention_days`` has deleted a
        succeeded step: its result, which later steps may need, is gone.
        """
        retried = await self._workflows.retry(workflow_id)
        if retried:
            await self._audit("workflow.retry", "workflow", workflow_id, actor=actor)
        return retried

    async def resume_workflow(self, workflow_id: str, *, actor: str = "api") -> bool:
        """Manually resume a suspended workflow (operator override of the wait)."""
        resumed = await self._workflows.resume_with_event(workflow_id, event_type=None, payload=None)
        if resumed:
            await self._audit("workflow.resume", "workflow", workflow_id, actor=actor)
        return resumed

    async def add_workflow_step(
        self, workflow_id: str, step: Step, *, actor: str = "api"
    ) -> bool:
        """Append a step to a running workflow (WF-009).

        The step is DAG-validated against the existing definition (unique
        name, known dependencies, no cycles) before it is persisted and
        scheduled. Terminal workflows reject the addition with ``False``.
        """
        added = await self._workflows.add_step(workflow_id, step)
        if added:
            await self._audit(
                "workflow.add_step",
                "workflow",
                workflow_id,
                actor=actor,
                details={"step": step.name or step.resolve_task_name()},
            )
        return added

    async def workflow_graph(self, workflow_id: str) -> dict[str, Any] | None:
        """Serializable DAG view: nodes, edges, statuses (PRD 16.4)."""
        document = await self.persistence.get_workflow_state(workflow_id)
        if document is None:
            return None
        document = dict(document)
        document["id"] = workflow_id
        return self._workflows.graph(document)

    async def list_workflows(self, *, status: str | None = None, limit: int = 50, offset: int = 0) -> Page:
        return await self.persistence.list_workflows(status=status, limit=limit, offset=offset)

    async def _advance_workflow(self, workflow_id: str) -> None:
        try:
            await self._workflows.advance(workflow_id)
        except Exception:
            logger.exception("workflow %s advance failed", workflow_id)


# --------------------------------------------------------------------------- #
# Defaults and helpers
# --------------------------------------------------------------------------- #
def _default_queue_backend() -> Any:
    from taskflow.backends.memory import MemoryQueue

    return MemoryQueue()


def _default_persistence_backend() -> Any:
    from taskflow.backends.memory import MemoryPersistence

    return MemoryPersistence()


def _default_result_backend() -> Any:
    from taskflow.backends.memory import MemoryResultStore

    return MemoryResultStore()


def _default_coordination() -> Any:
    from taskflow.backends.memory import MemoryCoordination

    return MemoryCoordination()


def _is_distributed(coordination: Any) -> bool:
    health = getattr(coordination, "health", None)
    if health is None:
        return False
    try:
        # synchronous capability probe without I/O where possible
        info = getattr(coordination, "capabilities", lambda: {"distributed": False})()
        return bool(info.get("distributed", False))
    except Exception:
        return False


def _normalize_router(
    routing: Router | Mapping[str, str] | RoutingStrategy | None, config: SchedulerConfig
) -> Router:
    if isinstance(routing, Router):
        return routing
    if routing is None and not config.routing_rules:
        return Router(default_queue=config.default_queue)
    if routing is None:
        return Router(config.routing_rules, default_queue=config.default_queue)
    if isinstance(routing, Mapping):
        return Router(routing, default_queue=config.default_queue)
    return Router(strategy=routing, default_queue=config.default_queue)


def _seconds(value: float | None) -> Any:
    from datetime import timedelta

    return timedelta(seconds=value or 0.0)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _event(name: str, /, **fields: Any) -> Any:
    """Build an event by name without importing the whole events module."""
    import taskflow.events.events as _events

    cls = getattr(_events, name)
    return cls(**fields)


def _saves_run_with_schedule(persistence: Any) -> bool:
    """Whether ``save_scheduled_invocation`` exists and may replace both saves.

    Not when a subclass or wrapper changed only the single saves: its code has
    to run for one-offs too.
    """
    if not callable(getattr(persistence, "save_scheduled_invocation", None)):
        return False
    names = ("save_scheduled_invocation", "save_invocation", "save_schedule")
    owners = {
        next((c for c in type(persistence).__mro__ if name in vars(c)), None) for name in names
    }
    return len(owners) == 1


def _apply_changes(record: ScheduleRecord, changes: Mapping[str, Any], now: datetime) -> bool:
    """Set *changes* on *record* and move its next run if they require it."""
    timing = (record.trigger, record.timezone, record.start_at)
    was_active = record.status is ScheduleStatus.ACTIVE and record.next_run_at is not None
    for name, value in changes.items():
        setattr(record, name, dict(value) if name == "trigger" else value)
    same_timing = timing == (record.trigger, record.timezone, record.start_at)
    activated = changes.get("status") is ScheduleStatus.ACTIVE and not was_active
    if "trigger" not in changes and same_timing and not activated:
        return True  # a run that is due stays due
    trigger = build_trigger(record.trigger, default_timezone=record.timezone)
    if "trigger" in changes and isinstance(trigger, OnceTrigger):
        record.next_run_at = to_utc(trigger.run_at)  # asked for just now
    elif not same_timing or activated:
        record.next_run_at = _next_run(record, trigger, now, keep=same_timing)
    return True


def _next_run(
    record: ScheduleRecord, trigger: Any, now: datetime, *, keep: bool = True
) -> datetime | None:
    """The run *record* continues with: with *keep*, its stored one if still ahead.

    Computing it anew would move jittered and fixed-delay runs. Every change of
    the timing recomputes the stored one, so it always belongs to the trigger.
    """
    if (owed := _owed_one_off(record, trigger)) is not None:
        return owed
    now = to_utc(now)
    if keep and record.next_run_at is not None and to_utc(record.next_run_at) > now:
        return record.next_run_at
    upcoming: datetime | None = trigger.next_fire_time(
        after=max(now, to_utc(record.start_at or now)),
        anchor=to_utc(record.start_at or record.created_at or now),
        last_fire=record.last_run_at,
    )
    return upcoming


def _owed_one_off(record: ScheduleRecord, trigger: Any) -> datetime | None:
    """``run_at`` of a one-off schedule that has not fired yet, however late.

    Computing the next fire after now would lose it once ``run_at`` has passed.
    One stored without a due time owes nothing unless ``schedule_once`` made it:
    ``@schedule(at=...)`` with a past date never fires.
    """
    if not isinstance(trigger, OnceTrigger) or record.last_run_at is not None:
        return None
    if record.next_run_at is None and "invocation_id" not in (record.options or {}):
        return None
    return to_utc(trigger.run_at)


def _describe_schedules(records: Sequence[ScheduleRecord]) -> str:
    return ", ".join(f"{r.id} ({r.status.value}, {r.run_count} runs)" for r in records)


def _rule_to_dict(rule: Any) -> dict[str, Any]:
    from taskflow.scheduler.triggers import _calendar_rule_to_dict

    return _calendar_rule_to_dict(rule)
