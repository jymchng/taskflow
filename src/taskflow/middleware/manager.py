"""Middleware chain management with deterministic ordering."""

from __future__ import annotations

import logging
from typing import Any

from taskflow.core.context import TaskContext
from taskflow.core.invocation import TaskInvocation
from taskflow.core.task import TaskDefinition
from taskflow.middleware.protocols import Middleware

logger = logging.getLogger("taskflow.middleware")

__all__ = ["MiddlewareManager"]


class MiddlewareManager:
    """Holds global and per-scope middlewares and invokes hooks in order.

    Resolution for a given execution: *global* middlewares plus the ones
    registered for the task name and for the queue, merged and sorted by
    ``(priority, registration sequence)``. Duplicates (same instance) are
    de-duplicated.
    """

    def __init__(self) -> None:
        self._global: list[_Entry] = []
        self._by_task: dict[str, list[_Entry]] = {}
        self._by_queue: dict[str, list[_Entry]] = {}
        self._sequence = 0

    # ------------------------------------------------------------------ #
    def add_global(self, middleware: Any) -> None:
        if not _is_enabled(middleware):
            return
        self._global.append(_Entry(middleware, self._sequence))
        self._sequence += 1

    def add_for_task(self, task_name: str, middleware: Any) -> None:
        if not _is_enabled(middleware):
            return
        self._by_task.setdefault(task_name, []).append(_Entry(middleware, self._sequence))
        self._sequence += 1

    def add_for_queue(self, queue: str, middleware: Any) -> None:
        if not _is_enabled(middleware):
            return
        self._by_queue.setdefault(queue, []).append(_Entry(middleware, self._sequence))
        self._sequence += 1

    def chain_for(self, *, task_name: str, queue: str) -> list[Middleware]:
        entries = list(self._global)
        entries.extend(self._by_task.get(task_name, ()))
        entries.extend(self._by_queue.get(queue, ()))
        seen: list[Middleware] = []
        ordered = sorted(entries, key=lambda entry: (entry.middleware.priority, entry.sequence))
        for entry in ordered:
            if entry.middleware not in seen:
                seen.append(entry.middleware)
        return seen

    def __len__(self) -> int:
        return len(self._global) + sum(len(v) for v in self._by_task.values()) + sum(
            len(v) for v in self._by_queue.values()
        )

    # ------------------------------------------------------------------ #
    # Hook invocation
    # ------------------------------------------------------------------ #
    async def run_before_enqueue(self, invocation: TaskInvocation, definition: TaskDefinition) -> None:
        """Critical hook chain: first exception propagates and aborts enqueue."""
        for middleware in self.chain_for(task_name=invocation.task_name, queue=invocation.queue):
            hook = getattr(middleware, "before_enqueue", None)
            if hook is not None:
                await hook(invocation, definition)

    async def run_before_execution(self, context: TaskContext, definition: TaskDefinition) -> None:
        """Critical hook chain: first exception fails the attempt."""
        for middleware in self.chain_for(task_name=context.task_name, queue=context.queue):
            hook = getattr(middleware, "before_execution", None)
            if hook is not None:
                await hook(context, definition)

    async def run_after_execution(self, context: TaskContext, definition: TaskDefinition, result: Any) -> None:
        """Best-effort hook chain (reverse order); errors logged, never raised."""
        for middleware in reversed(self.chain_for(task_name=context.task_name, queue=context.queue)):
            hook = getattr(middleware, "after_execution", None)
            if hook is None:
                continue
            try:
                await hook(context, definition, result)
            except Exception:
                logger.exception(
                    "middleware %s after_execution failed for task %s (ignored)",
                    type(middleware).__name__,
                    context.task_name,
                )

    async def run_on_failure(
        self, context: TaskContext, definition: TaskDefinition, exception: BaseException
    ) -> None:
        for middleware in reversed(self.chain_for(task_name=context.task_name, queue=context.queue)):
            hook = getattr(middleware, "on_failure", None)
            if hook is None:
                continue
            try:
                await hook(context, definition, exception)
            except Exception:
                logger.exception(
                    "middleware %s on_failure failed for task %s (ignored)",
                    type(middleware).__name__,
                    context.task_name,
                )

    async def run_on_retry(
        self, context: TaskContext, definition: TaskDefinition, exception: BaseException, delay: float
    ) -> None:
        for middleware in reversed(self.chain_for(task_name=context.task_name, queue=context.queue)):
            hook = getattr(middleware, "on_retry", None)
            if hook is None:
                continue
            try:
                await hook(context, definition, exception, delay)
            except Exception:
                logger.exception(
                    "middleware %s on_retry failed for task %s (ignored)",
                    type(middleware).__name__,
                    context.task_name,
                )

    async def run_on_timeout(self, context: TaskContext, definition: TaskDefinition) -> None:
        for middleware in reversed(self.chain_for(task_name=context.task_name, queue=context.queue)):
            hook = getattr(middleware, "on_timeout", None)
            if hook is None:
                continue
            try:
                await hook(context, definition)
            except Exception:
                logger.exception(
                    "middleware %s on_timeout failed for task %s (ignored)",
                    type(middleware).__name__,
                    context.task_name,
                )


class _Entry:
    __slots__ = ("middleware", "sequence")

    def __init__(self, middleware: Any, sequence: int) -> None:
        self.middleware = middleware
        self.sequence = sequence


def _is_enabled(middleware: Middleware) -> bool:
    return bool(getattr(middleware, "enabled", True))
