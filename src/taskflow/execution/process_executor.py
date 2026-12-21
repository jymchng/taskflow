"""Process-pool executor for CPU-bound tasks.

Transport note: the queue payload is always serialized with the configured
(and optionally signed) taskflow serializer. The *in-process* hand-off to the
process pool necessarily uses ``pickle`` for the callable reference and
arguments — this is trusted local code, distinct from untrusted queue
payloads. Only top-level functions with picklable arguments are supported.
"""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from datetime import UTC, datetime
from pickle import PicklingError
from typing import Any

from taskflow.core.context import TaskContext
from taskflow.core.task import TaskDefinition
from taskflow.exceptions import ExecutionError
from taskflow.execution.base import BaseExecutor
from taskflow.execution.executor import ExecutionOutcome, resolve_execution_kind

__all__ = ["ProcessPoolExecutorAdapter"]


class _UnpicklableTargetError(ExecutionError):
    pass


def _run_in_process(fn: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    """Executed inside the worker process."""
    return fn(*args, **kwargs)


class ProcessPoolExecutorAdapter(BaseExecutor):
    """Runs CPU-bound sync tasks in separate processes.

    Deadline expiry cannot terminate a running process via
    ``concurrent.futures``; the attempt is marked ``timed_out`` and the
    process is left to finish (its result is discarded). For hard process
    termination implement a custom executor (e.g. subprocess-based).
    """

    name = "processes"

    def __init__(self, *, concurrency: int = 2, max_tasks_per_child: int | None = None) -> None:
        super().__init__(concurrency=concurrency)
        self._max_workers = concurrency
        self._max_tasks_per_child = max_tasks_per_child
        self._pool: ProcessPoolExecutor | None = None

    async def start(self) -> None:
        await super().start()
        if self._pool is None:
            self._pool = ProcessPoolExecutor(
                max_workers=self._max_workers, max_tasks_per_child=self._max_tasks_per_child
            )

    async def stop(self, *, grace: float | None = None) -> None:
        await super().stop(grace=grace)
        if self._pool is not None:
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
        kind = resolve_execution_kind(definition)
        if kind == "async":
            raise RuntimeError(
                f"task {definition.name} is a native coroutine; process execution cannot await it. "
                "Split the CPU-bound core into a sync helper."
            )
        if definition._wants_context() and "context" in kwargs:
            raise ValueError(
                f"task {definition.name}: TaskContext injection is not available in process mode "
                "(contexts are not picklable); read cancellation via the return value instead"
            )
        if definition._wants_context():
            raise RuntimeError(
                f"task {definition.name} declares a TaskContext parameter; process mode does not "
                "support context injection (see ProcessPoolExecutorAdapter docs)"
            )

        pool = self._pool
        assert pool is not None
        start = time.monotonic()
        if timeout is not None and context.deadline is None:
            context.deadline = datetime.fromtimestamp(time.time() + timeout, tz=UTC)
        loop = asyncio.get_running_loop()

        async def runner() -> ExecutionOutcome:
            submit = loop.run_in_executor(pool, _run_in_process, definition.func, args, kwargs)
            try:
                if timeout is not None:
                    raw = await asyncio.wait_for(asyncio.shield(submit), timeout=timeout)
                else:
                    raw = await submit
            except TimeoutError:
                context.request_cancellation()
                return ExecutionOutcome(
                    status="timeout",
                    exception=ExecutionError(
                        f"task {definition.name} exceeded its {timeout}s process deadline "
                        "(the process cannot be force-terminated)"
                    ),
                    duration=timeout or 0.0,
                )
            except asyncio.CancelledError:
                if context.is_cancelled():
                    return ExecutionOutcome(
                        status="cancelled",
                        exception=ExecutionError(f"task {definition.name} was cancelled"),
                        duration=time.monotonic() - start,
                    )
                raise
            except (BrokenProcessPool, PicklingError) as exc:
                return ExecutionOutcome(
                    status="failed",
                    exception=_UnpicklableTargetError(
                        f"process execution failed for {definition.name}: {exc!r}. "
                        "Tasks must be module-level functions with picklable arguments."
                    ),
                    duration=time.monotonic() - start,
                )
            return ExecutionOutcome(status="succeeded", result=raw, duration=time.monotonic() - start)

        return await self._guarded_execute(context.execution_id, context, runner)
