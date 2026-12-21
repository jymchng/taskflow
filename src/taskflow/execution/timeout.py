"""Deadline enforcement and outcome classification.

Timeout semantics (documented, deterministic):

* async tasks: enforced with ``asyncio.timeout`` — the coroutine itself is
  cancelled at the deadline; ``TimeoutError`` is converted into a ``timeout``
  outcome.
* thread/process tasks: the callable runs off-loop; the *awaiting* side stops
  waiting at the deadline and the attempt is marked ``timed_out``. The
  underlying thread or process cannot be force-terminated by Python, so
  taskflow signals cooperative cancellation via the ``TaskContext`` and
  abandons the worker. Arbitrary sync code is never claimed to be safely
  killable (see docs/architecture/guarantees.md).
"""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import time
from collections.abc import Callable
from concurrent.futures import Executor as ConcurrencyExecutor
from typing import Any

from taskflow.core.context import TaskContext
from taskflow.exceptions import TaskCancelledError, TaskTimeoutError
from taskflow.execution.executor import ExecutionOutcome

__all__ = ["run_callable_with_deadline"]


async def run_callable_with_deadline(
    runner: Callable[[], Any],
    *,
    context: TaskContext,
    timeout: float | None,
    kind: str,
    pool: ConcurrencyExecutor | None = None,
) -> ExecutionOutcome:
    """Run *runner* (returns a value or awaitable) and enforce the deadline.

    ``kind`` is ``"async"``, ``"thread"`` or ``"process"``. For off-loop
    kinds, ``pool`` optionally selects a specific
    ``concurrent.futures.Executor`` (thread/process adapters pass their own;
    ``None`` uses the loop's default thread executor).
    """
    start = time.monotonic()
    if kind == "async":
        try:
            if timeout is not None:
                async with asyncio.timeout(timeout):
                    outcome, duration = await _run_async(runner)
            else:
                outcome, duration = await _run_async(runner)
        except TimeoutError:
            return _timeout_outcome(context, timeout, time.monotonic() - start)
        except asyncio.CancelledError:
            if context.is_cancelled():
                return _cancelled_outcome(context, time.monotonic() - start)
            raise
        outcome.duration = duration
        return outcome

    # Off-loop kinds. Capture the ambient context (including the active
    # TaskContext contextvar) so sync code can call get_current_context().
    captured = contextvars.copy_context()
    loop = asyncio.get_running_loop()
    future = loop.run_in_executor(pool, lambda: captured.run(_sync_result, runner))
    try:
        if timeout is not None:
            raw = await asyncio.wait_for(asyncio.shield(future), timeout=timeout)
        else:
            raw = await future
    except TimeoutError:
        # Cooperative hook: let blocking code observe cancellation if it can.
        context.request_cancellation()
        return _timeout_outcome(context, timeout, time.monotonic() - start, terminated=False)
    except asyncio.CancelledError:
        if context.is_cancelled():
            return _cancelled_outcome(context, time.monotonic() - start)
        raise
    outcome, duration = raw
    # PRD 8.2: sync callables may return awaitables; the loop side awaits them.
    if outcome.status == "succeeded" and inspect.isawaitable(outcome.result):
        awaitable_start = time.monotonic()
        try:
            outcome.result = await outcome.result
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except BaseException as exc:
            outcome.status = "failed"
            outcome.exception = exc
        duration += time.monotonic() - awaitable_start
    outcome.duration = duration
    return outcome


# ---------------------------------------------------------------------- #
async def _run_async(runner: Callable[[], Any]) -> tuple[ExecutionOutcome, float]:
    """Run an on-loop callable, classifying its result or exception.

    Same semantics as ``measure(_await_result(runner))`` with one coroutine
    frame and one ``isawaitable`` probe fewer on the hot path.
    """
    start = time.monotonic()
    try:
        result = runner()
        if inspect.isawaitable(result):
            result = await result
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:
        return ExecutionOutcome(status="failed", exception=exc), time.monotonic() - start
    return ExecutionOutcome(status="succeeded", result=result), time.monotonic() - start


def _sync_result(runner: Callable[[], Any]) -> tuple[ExecutionOutcome, float]:
    """Runs inside a worker thread/process: call and time, never await."""
    start = time.monotonic()
    try:
        result = runner()
    except BaseException as exc:
        return ExecutionOutcome(status="failed", exception=exc), time.monotonic() - start
    return ExecutionOutcome(status="succeeded", result=result), time.monotonic() - start


def _timeout_outcome(
    context: TaskContext, timeout: float | None, duration: float, *, terminated: bool = True
) -> ExecutionOutcome:
    suffix = "" if terminated else " (the underlying thread/process cannot be force-terminated)"
    return ExecutionOutcome(
        status="timeout",
        exception=TaskTimeoutError(f"task {context.task_name} exceeded its {timeout}s deadline{suffix}"),
        duration=duration,
    )


def _cancelled_outcome(context: TaskContext, duration: float) -> ExecutionOutcome:
    return ExecutionOutcome(
        status="cancelled",
        exception=TaskCancelledError(f"task {context.task_name} was cancelled during execution"),
        duration=duration,
    )
