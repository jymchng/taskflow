"""Built-in middleware implementations."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

from taskflow.core.context import TaskContext
from taskflow.core.task import TaskDefinition

__all__ = [
    "ErrorReportingMiddleware",
    "LoggingMiddleware",
    "MetricsMiddleware",
    "TimingMiddleware",
]

logger = logging.getLogger("taskflow.middleware")


class LoggingMiddleware:
    """Structured lifecycle logging.

    Task arguments are never logged — only ids, names, queues and attempts
    (sensitive data safety, PRD 19.1).
    """

    priority = 10
    enabled = True

    def __init__(self, *, logger_name: str = "taskflow.lifecycle") -> None:
        self._logger = logging.getLogger(logger_name)

    async def before_execution(self, context: TaskContext, definition: TaskDefinition) -> None:
        self._logger.info(
            "task_start task=%s invocation=%s attempt=%s queue=%s worker=%s",
            context.task_name,
            context.invocation_id,
            context.attempt,
            context.queue,
            context.worker_id,
        )

    async def after_execution(self, context: TaskContext, definition: TaskDefinition, result: Any) -> None:
        self._logger.info(
            "task_succeed task=%s invocation=%s attempt=%s duration=%.3fs",
            context.task_name,
            context.invocation_id,
            context.attempt,
            context.metadata.get("duration", 0.0),
        )

    async def on_failure(self, context: TaskContext, definition: TaskDefinition, exception: BaseException) -> None:
        self._logger.error(
            "task_fail task=%s invocation=%s attempt=%s error=%s:%s",
            context.task_name,
            context.invocation_id,
            context.attempt,
            type(exception).__name__,
            exception,
        )

    async def on_retry(self, context: TaskContext, definition: TaskDefinition, exception: BaseException, delay: float) -> None:
        self._logger.warning(
            "task_retry task=%s invocation=%s next_attempt=%s delay=%.2fs error=%s:%s",
            context.task_name,
            context.invocation_id,
            context.attempt + 1,
            delay,
            type(exception).__name__,
            exception,
        )

    async def on_timeout(self, context: TaskContext, definition: TaskDefinition) -> None:
        self._logger.error(
            "task_timeout task=%s invocation=%s attempt=%s deadline=%s",
            context.task_name,
            context.invocation_id,
            context.attempt,
            context.deadline,
        )


class TimingMiddleware:
    """Records execution duration into ``context.metadata['duration']``."""

    priority = 20
    enabled = True

    def __init__(self, *, observer: Callable[[TaskContext, float], None] | None = None) -> None:
        self._observer = observer

    async def before_execution(self, context: TaskContext, definition: TaskDefinition) -> None:
        context.metadata["timing.started"] = time.monotonic()

    async def after_execution(self, context: TaskContext, definition: TaskDefinition, result: Any) -> None:
        started = context.metadata.pop("timing.started", None)
        duration = time.monotonic() - started if isinstance(started, float) else 0.0
        context.metadata["duration"] = duration
        if self._observer is not None:
            self._observer(context, duration)

    async def on_failure(self, context: TaskContext, definition: TaskDefinition, exception: BaseException) -> None:
        started = context.metadata.pop("timing.started", None)
        if isinstance(started, float):
            context.metadata["duration"] = time.monotonic() - started


class MetricsMiddleware:
    """Feeds lifecycle counters/histograms to a metrics collector.

    The collector is structural: it must provide ``incr(name, value=1,
    tags=None)`` and ``observe(name, value, tags=None)``. Any collector
    implementing these methods works, including ``InMemoryMetricsCollector``
    and the optional Prometheus adapter.
    """

    priority = 30
    enabled = True

    def __init__(self, collector: Any) -> None:
        self._collector = collector

    def _tags(self, context: TaskContext) -> dict[str, str]:
        return {"task": context.task_name, "queue": context.queue}

    async def after_execution(self, context: TaskContext, definition: TaskDefinition, result: Any) -> None:
        self._collector.incr("taskflow_tasks_completed", tags=self._tags(context))
        duration = context.metadata.get("duration")
        if isinstance(duration, (int, float)):
            self._collector.observe("taskflow_execution_duration_seconds", float(duration), tags=self._tags(context))

    async def on_failure(self, context: TaskContext, definition: TaskDefinition, exception: BaseException) -> None:
        self._collector.incr("taskflow_tasks_failed", tags=self._tags(context))

    async def on_retry(self, context: TaskContext, definition: TaskDefinition, exception: BaseException, delay: float) -> None:
        self._collector.incr("taskflow_tasks_retried", tags=self._tags(context))

    async def on_timeout(self, context: TaskContext, definition: TaskDefinition) -> None:
        self._collector.incr("taskflow_tasks_timed_out", tags=self._tags(context))


class ErrorReportingMiddleware:
    """Forwards failures to a custom handler (Sentry hook, alerting, ...)."""

    priority = 40
    enabled = True

    def __init__(self, handler: Callable[[TaskContext, BaseException], Any]) -> None:
        self._handler = handler

    async def on_failure(self, context: TaskContext, definition: TaskDefinition, exception: BaseException) -> None:
        outcome = self._handler(context, exception)
        if hasattr(outcome, "__await__"):
            await outcome
