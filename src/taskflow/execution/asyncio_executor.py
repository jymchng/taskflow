"""Asyncio executor: the default execution strategy.

Async callables run on the event loop; sync callables transparently run in a
thread pool so the loop is never blocked. CPU-bound work should explicitly
request ``execution_mode="process"``.
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

from taskflow.core.context import TaskContext
from taskflow.core.task import TaskDefinition
from taskflow.execution.base import BaseExecutor
from taskflow.execution.executor import ExecutionOutcome, resolve_execution_kind, wants_context
from taskflow.execution.timeout import run_callable_with_deadline

__all__ = ["AsyncioExecutor"]


class AsyncioExecutor(BaseExecutor):
    """Default executor.

    Args:
        concurrency: Maximum simultaneously running attempts (``None`` =
            unbounded within this executor; global task limits are enforced
            separately by the limits subsystem).
        thread_pool: Optional ``concurrent.futures.ThreadPoolExecutor`` used
            for sync callables; ``None`` uses the loop's default executor.
    """

    name = "asyncio"

    def __init__(
        self,
        *,
        concurrency: int | None = None,
        thread_pool: ThreadPoolExecutor | None = None,
    ) -> None:
        super().__init__(concurrency=concurrency)
        self._thread_pool = thread_pool

    async def execute(
        self,
        definition: TaskDefinition,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        context: TaskContext,
        *,
        timeout: float | None = None,
    ) -> ExecutionOutcome:
        kind = resolve_execution_kind(definition)
        if kind == "process":
            raise RuntimeError(
                f"task {definition.name} requests process execution; use ProcessPoolExecutorAdapter"
            )
        call_kwargs = kwargs
        if wants_context(definition):
            if "context" in call_kwargs:
                raise ValueError(
                    f"task {definition.name}: 'context' is injected automatically; remove it from kwargs"
                )
            call_kwargs = {**kwargs, "context": context}
        fn = definition.func

        if timeout is not None and context.deadline is None:
            context.deadline = datetime.fromtimestamp(time.time() + timeout, tz=UTC)

        return await self._guarded_execute(
            context.execution_id,
            context,
            lambda: run_callable_with_deadline(
                lambda: fn(*args, **call_kwargs),
                context=context,
                timeout=timeout,
                kind=kind,
                pool=self._thread_pool,
            ),
        )
