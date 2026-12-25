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
from multiprocessing import get_context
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


class _Slot:
    """One child process, replaced after it dies.

    ``concurrent.futures`` gives up a whole pool when any of its processes
    dies and fails every task in it. A pool of one confines that to the task
    that was running there.
    """

    def __init__(self, max_tasks_per_child: int | None) -> None:
        # Counted here because ProcessPoolExecutor(max_tasks_per_child=...) can
        # hang: with work queued it may not replace a child that hit its limit.
        self._max_tasks = max_tasks_per_child
        # As ProcessPoolExecutor does: children replaced regularly are not forked.
        self._mp_context = None if max_tasks_per_child is None else get_context("spawn")
        self._started = 0
        self._pool: ProcessPoolExecutor | None = None

    def submit(self, fn: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> asyncio.Future[Any]:
        """Start *fn* in the child, creating the child when there is none."""
        loop = asyncio.get_running_loop()
        if self._started == self._max_tasks:
            self.discard()
        self._started += 1
        if self._pool is not None:
            try:
                return loop.run_in_executor(self._pool, _run_in_process, fn, args, kwargs)
            except BrokenProcessPool:
                self.discard()  # died while idle: *fn* has not started
                self._started = 1
        self._pool = ProcessPoolExecutor(max_workers=1, mp_context=self._mp_context)
        return loop.run_in_executor(self._pool, _run_in_process, fn, args, kwargs)

    def discard(self) -> None:
        """Let go of an idle or dead child; the next submit starts a new one."""
        self._started = 0
        if self._pool is not None:
            self._pool.shutdown(wait=False)
            self._pool = None

    def shutdown(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=True, cancel_futures=True)
        self.discard()


class ProcessPoolExecutorAdapter(BaseExecutor):
    """Runs CPU-bound sync tasks in separate processes.

    A child process that dies (killed, out of memory, ``os._exit``) fails only
    the attempt it was running, which then follows the task's retry policy. A
    new child is started when the next attempt needs it, so there is at most
    one restart per attempt.

    Deadline expiry cannot terminate a running process via
    ``concurrent.futures``; the attempt is marked ``timed_out`` and the
    process is left to finish (its result is discarded). For hard process
    termination implement a custom executor (e.g. subprocess-based).
    """

    name = "processes"

    def __init__(self, *, concurrency: int = 2, max_tasks_per_child: int | None = None) -> None:
        if max_tasks_per_child is not None and max_tasks_per_child < 1:
            raise ValueError("max_tasks_per_child must be >= 1")
        super().__init__(concurrency=concurrency)
        self._slots = [_Slot(max_tasks_per_child) for _ in range(concurrency)]
        # Slots whose child is free, most recently used last so that a warm
        # child is preferred over starting another one.
        self._free: asyncio.LifoQueue[_Slot] | None = None

    async def start(self) -> None:
        await super().start()
        if self._free is None:
            self._free = asyncio.LifoQueue()
            for slot in self._slots:
                self._free.put_nowait(slot)

    async def stop(self, *, grace: float | None = None) -> None:
        await super().stop(grace=grace)
        self._free = None
        for slot in self._slots:
            slot.shutdown()

    async def _run(
        self,
        free: asyncio.LifoQueue[_Slot],
        fn: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        """Run *fn* in a free child.

        The slot is given back when the child is done, not when the caller
        stops waiting: a timed-out task keeps its child busy.
        """
        slot = await free.get()
        try:
            future = slot.submit(fn, args, kwargs)
        except BaseException:
            slot.discard()
            free.put_nowait(slot)
            raise

        def give_back(done: asyncio.Future[Any]) -> None:
            died = not done.cancelled() and isinstance(done.exception(), BrokenProcessPool)
            if died and self._free is free:  # else stop() already cleaned up
                slot.discard()
            free.put_nowait(slot)

        future.add_done_callback(give_back)
        return await asyncio.shield(future)

    async def execute(
        self,
        definition: TaskDefinition,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        context: TaskContext,
        *,
        timeout: float | None = None,
    ) -> ExecutionOutcome:
        if self._free is None:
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

        free = self._free
        assert free is not None
        start = time.monotonic()
        if timeout is not None and context.deadline is None:
            context.deadline = datetime.fromtimestamp(time.time() + timeout, tz=UTC)

        async def runner() -> ExecutionOutcome:
            try:
                raw = await asyncio.wait_for(
                    self._run(free, definition.func, args, kwargs), timeout=timeout
                )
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
            except BrokenProcessPool:
                return ExecutionOutcome(
                    status="failed",
                    exception=ExecutionError(
                        f"the child process running {definition.name} died before returning a "
                        "result (killed, out of memory, or exited)"
                    ),
                    duration=time.monotonic() - start,
                )
            except PicklingError as exc:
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
