"""Shared execution bookkeeping: concurrency, cancel tracking, draining."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from taskflow.core.context import TaskContext, reset_current_context, set_current_context
from taskflow.execution.executor import ExecutionOutcome

__all__ = ["BaseExecutor", "measure"]

logger = logging.getLogger("taskflow.execution")

# How long stop() waits for cancelled attempts to unwind.
_UNWIND_TIMEOUT = 5.0


class BaseExecutor:
    """Common plumbing for executors.

    Provides a concurrency semaphore, a registry of in-flight attempts keyed
    by execution id (used for cooperative cancellation), and graceful
    draining on stop.
    """

    name = "base"

    def __init__(self, *, concurrency: int | None = None) -> None:
        if concurrency is not None and concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self._concurrency = concurrency
        self._semaphore: asyncio.Semaphore | None = asyncio.Semaphore(concurrency) if concurrency else None
        self._running: dict[str, asyncio.Task[ExecutionOutcome]] = {}
        self._contexts: dict[str, TaskContext] = {}
        # Attempts given up by abandon_execution() that are still running.
        self._abandoned: set[str] = set()
        self._started = False
        self._stopping = False

    # ------------------------------------------------------------------ #
    async def start(self) -> None:
        self._started = True
        self._stopping = False

    async def stop(self, *, grace: float | None = None) -> None:
        """Stop accepting work and wait (up to *grace*) for in-flight attempts.

        Attempts still running after the grace period are cancelled
        cooperatively (their contexts are marked cancelled) and get up to 5
        seconds to unwind. One that suppresses cancellation for longer is left
        running, as is one already given up by :meth:`abandon_execution`:
        waiting for it could block shutdown forever. Threads or
        processes that ignore cooperative cancellation cannot be force-killed
        by Python; this is documented platform behaviour, not a guarantee.
        """
        self._stopping = True
        pending = [
            task
            for execution_id, task in self._running.items()
            if not task.done() and execution_id not in self._abandoned
        ]
        if not pending:
            self._started = False
            return
        if grace is None:
            await asyncio.gather(*pending, return_exceptions=True)
        else:
            _, still_pending = await asyncio.wait(pending, timeout=grace)
            for task in still_pending:
                context = self._contexts.get(_find_execution_id(self._contexts, self._running, task) or "")
                if context is not None:
                    context.request_cancellation()
                task.cancel()
            if still_pending:
                _, stuck = await asyncio.wait(still_pending, timeout=_UNWIND_TIMEOUT)
                for task in stuck:
                    logger.warning(
                        "%s ignored cancellation for %.0fs; stopping without it",
                        task.get_name(),
                        _UNWIND_TIMEOUT,
                    )
        self._started = False

    @property
    def active_count(self) -> int:
        return sum(1 for t in self._running.values() if not t.done())

    async def cancel_execution(self, execution_id: str) -> bool:
        """Cooperatively cancel an in-flight attempt."""
        task = self._running.get(execution_id)
        context = self._contexts.get(execution_id)
        if context is not None:
            context.request_cancellation()
        if task is not None and not task.done():
            task.cancel()
            return True
        return False

    async def abandon_execution(self, execution_id: str, *, timeout: float) -> bool:
        """Cancel an in-flight attempt and wait for it to unwind.

        Returns ``False`` when the attempt is still running after *timeout*
        (it suppresses cancellation). For thread and process kinds only the
        awaiting side unwinds; the callable itself cannot be terminated.
        """
        task = self._running.get(execution_id)
        if task is None:
            return True
        await self.cancel_execution(execution_id)
        done, _ = await asyncio.wait({task}, timeout=timeout)
        if not done:
            self._abandoned.add(execution_id)
        return bool(done)

    # ------------------------------------------------------------------ #
    async def _guarded_execute(
        self,
        execution_id: str,
        context: TaskContext,
        runner: Any,
    ) -> ExecutionOutcome:
        """Run *runner* (async, returns ``ExecutionOutcome``) under bookkeeping."""
        if self._stopping:
            raise RuntimeError(f"{type(self).__name__} is stopping; no new executions accepted")

        async def _tracked() -> ExecutionOutcome:
            if self._semaphore is not None:
                await self._semaphore.acquire()
            token = set_current_context(context)
            try:
                return await runner()
            finally:
                reset_current_context(token)
                self._running.pop(execution_id, None)
                self._contexts.pop(execution_id, None)
                self._abandoned.discard(execution_id)
                if self._semaphore is not None:
                    self._semaphore.release()

        task = asyncio.create_task(_tracked(), name=f"taskflow-exec-{execution_id}")
        self._running[execution_id] = task
        self._contexts[execution_id] = context
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # The awaiting worker coroutine was cancelled (e.g. worker
            # shutdown); the attempt task keeps running until explicitly
            # cancelled via cancel_execution()/abandon_execution() or drained
            # in stop().
            raise


def _find_execution_id(
    contexts: dict[str, Any], running: dict[str, asyncio.Task[ExecutionOutcome]], target: asyncio.Task[Any]
) -> str | None:
    for exec_id, task in running.items():
        if task is target:
            return exec_id
    return None


async def measure(coro: Any) -> tuple[ExecutionOutcome, float]:
    """Await *coro*, converting its value or exception into an outcome, timed.

    Cancellation (deadline enforcement, cooperative cancel) and interpreter
    exits propagate — they are lifecycle signals, not task failures.
    """
    start = time.monotonic()
    try:
        result = await coro
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:
        return ExecutionOutcome(status="failed", exception=exc), time.monotonic() - start
    return ExecutionOutcome(status="succeeded", result=result), time.monotonic() - start
