"""taskflow — a backend-agnostic, async-first Python task scheduling and
execution framework.

Quick start::

    from taskflow import Scheduler, task

    @task()
    async def send_email(user_id: int) -> dict:
        return {"sent": True}

    async def main():
        scheduler = Scheduler()
        await scheduler.start()
        handle = await scheduler.enqueue(send_email, user_id=123)
        print(await handle.result())
        await scheduler.stop()

Compose infrastructure explicitly::

    from taskflow import Scheduler
    from taskflow.backends.redis import RedisQueue
    from taskflow.backends.postgres import PostgresPersistence, PostgresResultStore

    scheduler = Scheduler(
        queue=RedisQueue("redis://localhost:6379/0"),
        persistence=PostgresPersistence("postgresql://localhost/taskflow"),
        results=PostgresResultStore("postgresql://localhost/taskflow"),
    )

The same task definitions run unchanged on any backend combination
(backend-agnostic by design; see docs/architecture/overview.md).

The public API is resolved lazily (PEP 562): importing ``taskflow`` only
loads this module and the version, while each name below is imported from
its subsystem on first access. ``__all__`` is unchanged, so
``from taskflow import *`` and type checkers still see the full API.
"""

from __future__ import annotations

import importlib
import sys
import types
from typing import TYPE_CHECKING, Any

from taskflow._version import __version__ as __version__

if TYPE_CHECKING:
    from taskflow.admin import AdminAPI
    from taskflow.app_events import (
        AppHandlerSpec,
        ApplicationEvent,
        ApplicationEventEngine,
        event_handler,
    )
    from taskflow.authz import (
        AuthorizationError,
        Authorizer,
        DefaultAuthorizer,
        Permission,
        Principal,
        Role,
    )
    from taskflow.checkpoints import Checkpoint, CheckpointError, CheckpointManager
    from taskflow.clock import Clock, FakeClock, SystemClock
    from taskflow.config.settings import AdaptiveConcurrencyConfig, SchedulerConfig, WorkerConfig
    from taskflow.core.context import TaskContext, get_current_context
    from taskflow.core.handle import TaskHandle
    from taskflow.core.registry import TaskRegistry
    from taskflow.core.states import ExecutionStatus, ScheduleStatus, TaskState, WorkerState
    from taskflow.core.task import CallableKind, CircuitBreakerSpec, RateLimitSpec, TaskDefinition
    from taskflow.decorators import middleware, on_event, schedule, task, worker
    from taskflow.events.bus import EventBus, Subscription
    from taskflow.events.events import Event
    from taskflow.exceptions import (
        BackendError,
        BackpressureError,
        ConfigurationError,
        LeaseLostError,
        QueueFullError,
        TaskExecutionError,
        TaskflowError,
        UnsupportedCapabilityError,
    )
    from taskflow.notifications import (
        DeliveryResult,
        DiscordNotifier,
        EmailNotifier,
        Notification,
        NotificationError,
        NotificationService,
        NotificationSettings,
        NotificationTemplate,
        Notifier,
        RoutingRule,
        TelegramNotifier,
    )
    from taskflow.reliability.circuit import (
        CircuitBreaker,
        CircuitBreakerRegistry,
        CircuitOpenError,
        CircuitState,
    )
    from taskflow.scheduler.composite import CompositeTrigger
    from taskflow.scheduler.event_trigger import EventTrigger
    from taskflow.scheduler.scheduler import Scheduler
    from taskflow.scheduler.schedules import Schedule, ScheduleSpec
    from taskflow.secrets import SecretRef
    from taskflow.shortcuts import as_completed, gather, managed, run_task, wait_all
    from taskflow.worker.worker import Worker
    from taskflow.workflow.workflow import ParallelGroup, Step, Workflow, WorkflowHandle

__all__ = [
    "AdaptiveConcurrencyConfig",
    "AdminAPI",
    "AppHandlerSpec",
    "ApplicationEvent",
    "ApplicationEventEngine",
    "AuthorizationError",
    "Authorizer",
    "BackendError",
    "BackpressureError",
    "CallableKind",
    "Checkpoint",
    "CheckpointError",
    "CheckpointManager",
    "CircuitBreaker",
    "CircuitBreakerRegistry",
    "CircuitBreakerSpec",
    "CircuitOpenError",
    "CircuitState",
    "Clock",
    "CompositeTrigger",
    "ConfigurationError",
    "DefaultAuthorizer",
    "DeliveryResult",
    "DiscordNotifier",
    "EmailNotifier",
    "Event",
    "EventBus",
    "EventTrigger",
    "ExecutionStatus",
    "FakeClock",
    "LeaseLostError",
    "Notification",
    "NotificationError",
    "NotificationService",
    "NotificationSettings",
    "NotificationTemplate",
    "Notifier",
    "ParallelGroup",
    "Permission",
    "Principal",
    "QueueFullError",
    "RateLimitSpec",
    "Role",
    "RoutingRule",
    "Schedule",
    "ScheduleSpec",
    "ScheduleStatus",
    "Scheduler",
    "SchedulerConfig",
    "SecretRef",
    "Step",
    "Subscription",
    "SystemClock",
    "TaskContext",
    "TaskDefinition",
    "TaskExecutionError",
    "TaskHandle",
    "TaskRegistry",
    "TaskState",
    "TaskflowError",
    "TelegramNotifier",
    "UnsupportedCapabilityError",
    "Worker",
    "WorkerConfig",
    "WorkerState",
    "Workflow",
    "WorkflowHandle",
    "as_completed",
    "event_handler",
    "gather",
    "get_current_context",
    "managed",
    "middleware",
    "on_event",
    "run_task",
    "schedule",
    "task",
    "wait_all",
    "worker",
]

#: Public name -> (defining module, attribute). Every entry in ``__all__``
#: must appear here (or be defined eagerly above, like ``__version__``).
_LAZY_ATTRIBUTES: dict[str, tuple[str, str]] = {
    "AdaptiveConcurrencyConfig": ("taskflow.config.settings", "AdaptiveConcurrencyConfig"),
    "AdminAPI": ("taskflow.admin", "AdminAPI"),
    "AppHandlerSpec": ("taskflow.app_events", "AppHandlerSpec"),
    "ApplicationEvent": ("taskflow.app_events", "ApplicationEvent"),
    "ApplicationEventEngine": ("taskflow.app_events", "ApplicationEventEngine"),
    "AuthorizationError": ("taskflow.authz", "AuthorizationError"),
    "Authorizer": ("taskflow.authz", "Authorizer"),
    "BackendError": ("taskflow.exceptions", "BackendError"),
    "BackpressureError": ("taskflow.exceptions", "BackpressureError"),
    "CallableKind": ("taskflow.core.task", "CallableKind"),
    "Checkpoint": ("taskflow.checkpoints", "Checkpoint"),
    "CheckpointError": ("taskflow.checkpoints", "CheckpointError"),
    "CheckpointManager": ("taskflow.checkpoints", "CheckpointManager"),
    "CircuitBreaker": ("taskflow.reliability.circuit", "CircuitBreaker"),
    "CircuitBreakerRegistry": ("taskflow.reliability.circuit", "CircuitBreakerRegistry"),
    "CircuitBreakerSpec": ("taskflow.core.task", "CircuitBreakerSpec"),
    "CircuitOpenError": ("taskflow.reliability.circuit", "CircuitOpenError"),
    "CircuitState": ("taskflow.reliability.circuit", "CircuitState"),
    "Clock": ("taskflow.clock", "Clock"),
    "CompositeTrigger": ("taskflow.scheduler.composite", "CompositeTrigger"),
    "ConfigurationError": ("taskflow.exceptions", "ConfigurationError"),
    "DefaultAuthorizer": ("taskflow.authz", "DefaultAuthorizer"),
    "DeliveryResult": ("taskflow.notifications", "DeliveryResult"),
    "DiscordNotifier": ("taskflow.notifications", "DiscordNotifier"),
    "EmailNotifier": ("taskflow.notifications", "EmailNotifier"),
    "Event": ("taskflow.events.events", "Event"),
    "EventBus": ("taskflow.events.bus", "EventBus"),
    "EventTrigger": ("taskflow.scheduler.event_trigger", "EventTrigger"),
    "ExecutionStatus": ("taskflow.core.states", "ExecutionStatus"),
    "FakeClock": ("taskflow.clock", "FakeClock"),
    "LeaseLostError": ("taskflow.exceptions", "LeaseLostError"),
    "Notification": ("taskflow.notifications", "Notification"),
    "NotificationError": ("taskflow.notifications", "NotificationError"),
    "NotificationService": ("taskflow.notifications", "NotificationService"),
    "NotificationSettings": ("taskflow.notifications", "NotificationSettings"),
    "NotificationTemplate": ("taskflow.notifications", "NotificationTemplate"),
    "Notifier": ("taskflow.notifications", "Notifier"),
    "ParallelGroup": ("taskflow.workflow.workflow", "ParallelGroup"),
    "Permission": ("taskflow.authz", "Permission"),
    "Principal": ("taskflow.authz", "Principal"),
    "QueueFullError": ("taskflow.exceptions", "QueueFullError"),
    "RateLimitSpec": ("taskflow.core.task", "RateLimitSpec"),
    "Role": ("taskflow.authz", "Role"),
    "RoutingRule": ("taskflow.notifications", "RoutingRule"),
    "Schedule": ("taskflow.scheduler.schedules", "Schedule"),
    "ScheduleSpec": ("taskflow.scheduler.schedules", "ScheduleSpec"),
    "ScheduleStatus": ("taskflow.core.states", "ScheduleStatus"),
    "Scheduler": ("taskflow.scheduler.scheduler", "Scheduler"),
    "SchedulerConfig": ("taskflow.config.settings", "SchedulerConfig"),
    "SecretRef": ("taskflow.secrets", "SecretRef"),
    "Step": ("taskflow.workflow.workflow", "Step"),
    "Subscription": ("taskflow.events.bus", "Subscription"),
    "SystemClock": ("taskflow.clock", "SystemClock"),
    "TaskContext": ("taskflow.core.context", "TaskContext"),
    "TaskDefinition": ("taskflow.core.task", "TaskDefinition"),
    "TaskExecutionError": ("taskflow.exceptions", "TaskExecutionError"),
    "TaskHandle": ("taskflow.core.handle", "TaskHandle"),
    "TaskRegistry": ("taskflow.core.registry", "TaskRegistry"),
    "TaskState": ("taskflow.core.states", "TaskState"),
    "TaskflowError": ("taskflow.exceptions", "TaskflowError"),
    "TelegramNotifier": ("taskflow.notifications", "TelegramNotifier"),
    "UnsupportedCapabilityError": ("taskflow.exceptions", "UnsupportedCapabilityError"),
    "Worker": ("taskflow.worker.worker", "Worker"),
    "WorkerConfig": ("taskflow.config.settings", "WorkerConfig"),
    "WorkerState": ("taskflow.core.states", "WorkerState"),
    "Workflow": ("taskflow.workflow.workflow", "Workflow"),
    "WorkflowHandle": ("taskflow.workflow.workflow", "WorkflowHandle"),
    "as_completed": ("taskflow.shortcuts", "as_completed"),
    "event_handler": ("taskflow.app_events", "event_handler"),
    "gather": ("taskflow.shortcuts", "gather"),
    "get_current_context": ("taskflow.core.context", "get_current_context"),
    "managed": ("taskflow.shortcuts", "managed"),
    "middleware": ("taskflow.decorators", "middleware"),
    "on_event": ("taskflow.decorators", "on_event"),
    "run_task": ("taskflow.shortcuts", "run_task"),
    "schedule": ("taskflow.decorators", "schedule"),
    "task": ("taskflow.decorators", "task"),
    "wait_all": ("taskflow.shortcuts", "wait_all"),
    "worker": ("taskflow.decorators", "worker"),
}

#: Public names that also exist as submodules of this package.
#:
#: NOTE: importing ``taskflow.middleware`` or ``taskflow.worker`` (directly or
#: through any other module) sets a same-named attribute on the package, which
#: would hide the public decorator. The package used to re-bind these names at
#: the end of this module after eagerly importing everything; the module type
#: below keeps that guarantee without the eager imports (PRD 4 public API:
#: task, schedule, middleware, worker).
_DECORATOR_NAMES = frozenset({"middleware", "schedule", "task", "worker"})


def __getattr__(name: str) -> Any:
    """Resolve a public API name on first access (PEP 562)."""
    target = _LAZY_ATTRIBUTES.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = target
    value = getattr(importlib.import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))


class _PublicAPIModule(types.ModuleType):
    """Module type that keeps decorator names ahead of same-named submodules."""

    def __getattribute__(self, name: str) -> Any:
        if name in _DECORATOR_NAMES:
            from taskflow import decorators

            return getattr(decorators, name)
        return types.ModuleType.__getattribute__(self, name)


sys.modules[__name__].__class__ = _PublicAPIModule
