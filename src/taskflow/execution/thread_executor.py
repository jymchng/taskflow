"""Thread-pool executor for blocking synchronous tasks."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

from taskflow.core.context import TaskContext
from taskflow.core.task import TaskDefinition
from taskflow.execution.base import BaseExecutor
from taskflow.execution.executor import ExecutionOutcome
from taskflow.execution.timeout import run_callable_with_deadline

__all__ = ["ThreadPoolExecutorAdapter"]


class ThreadPoolExecutorAdapter(BaseExecutor):
    """Runs sync tasks in a dedicated, configurable thread pool.

    Threads are never force-terminated: on deadline expiry the attempt is
    marked ``timed_out`` and the thread is abandoned (it may still finish and
    its result is then discarded). Tasks that loop should poll
    ``context.is_cancelled()`` to exit promptly.
    """

    name = "threads"

    def __init__(self, *, concurrency: int = 8, thread_name_prefix: str = "taskflow") -> None:
        super().__init__(concurrency=concurrency)
        self._max_workers = concurrency
        self._prefix = thread_name_prefix
        self._pool: ThreadPoolExecutor | None = None
        self._owns_pool = True

    def use_external_pool(self, pool: ThreadPoolExecutor) -> None:
        """Share an application-owned pool instead of creating one."""
        self._pool = pool
        self._owns_pool = False

    async def start(self) -> None:
        await super().start()
        if self._pool is None:
            self._pool = ThreadPoolExecutor(
                max_workers=self._max_workers, thread_name_prefix=self._prefix
            )

    async def stop(self, *, grace: float | None = None) -> None:
        await super().stop(grace=grace)
        if self._pool is not None and self._owns_pool:
            self._pool.shutdown(wait=True, cancel_futures=True)
            self._pool = None

    async def execute(
        self,
        definition: TaskDefinition,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        context: TaskContext,
        *,
        timeout: float | None = None,
    ) -> ExecutionOutcome:
        if self._pool is None:
            await self.start()
        call_kwargs = dict(kwargs)
        if definition._wants_context():
            if "context" in call_kwargs:
                raise ValueError(
                    f"task {definition.name}: 'context' is injected automatically; remove it from kwargs"
                )
            call_kwargs["context"] = context
        fn = definition.func

        if timeout is not None and context.deadline is None:
            context.deadline = datetime.fromtimestamp(time.time() + timeout, tz=UTC)

        assert self._pool is not None
        return await self._guarded_execute(
            context.execution_id,
            context,
            lambda: run_callable_with_deadline(
                lambda: fn(*args, **call_kwargs),
                context=context,
                timeout=timeout,
                kind="thread",
                pool=self._pool,
            ),
        )
