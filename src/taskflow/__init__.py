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
"""

from __future__ import annotations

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

# NOTE: decorators are imported under aliases and re-bound at the very end
# of this module: submodule imports above (taskflow.middleware, taskflow.worker)
# overwrite same-named attributes on the package, so the public decorator names
# must be assigned last (PRD 4 public API: task, schedule, middleware, worker).
from taskflow.decorators import (
    middleware as _middleware_decorator,
)
from taskflow.decorators import (
    on_event,
)
from taskflow.decorators import (
    schedule as _schedule_decorator,
)
from taskflow.decorators import (
    task as _task_decorator,
)
from taskflow.decorators import (
    worker as _worker_decorator,
)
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

__version__ = "0.3.0"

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
    "EventTrigger",
    "ExecutionStatus",
    "FakeClock",
    "LeaseLostError",
    "ParallelGroup",
    "Permission",
    "Principal",
    "QueueFullError",
    "RateLimitSpec",
    "Role",
    "Schedule",
    "ScheduleSpec",
    "ScheduleStatus",
    "Scheduler",
    "SchedulerConfig",
    "SecretRef",
    "Step",
    "SystemClock",
    "TaskContext",
    "TaskDefinition",
    "TaskExecutionError",
    "TaskHandle",
    "TaskRegistry",
    "TaskState",
    "TaskflowError",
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

# Final public decorator bindings (see note above).
task = _task_decorator
schedule = _schedule_decorator
middleware = _middleware_decorator
worker = _worker_decorator
