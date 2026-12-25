"""Executor tests: callable kinds, timeouts, cancellation, context injection."""

import asyncio
import contextlib
import sys

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, Worker
from taskflow.core.context import TaskContext, get_current_context
from taskflow.core.states import TaskState
from taskflow.core.task import TaskDefinition, classify_callable
from taskflow.exceptions import TaskTimeoutError
from taskflow.execution.asyncio_executor import AsyncioExecutor
from taskflow.execution.process_executor import ProcessPoolExecutorAdapter
from taskflow.execution.thread_executor import ThreadPoolExecutorAdapter


def square(x: int) -> int:
    """Module-level sync function for the process pool."""
    return x * x


def _context(execution_id: str = "e1") -> TaskContext:
    import uuid

    return TaskContext(
        task_id="t1",
        task_name="demo",
        invocation_id="i1",
        execution_id=execution_id or uuid.uuid4().hex,
        attempt=1,
        queue="default",
        worker_id="w1",
        _cancel_event=asyncio.Event(),
    )


def _definition(fn, **overrides):
    defaults = dict(func=fn, name="demo")
    defaults.update(overrides)
    return TaskDefinition(**defaults)


async def test_classify_every_callable_kind():
    class AsyncCallable:
        async def __call__(self): ...

    class SyncCallable:
        def __call__(self): ...

    import functools

    async def async_fn(): ...

    def sync_fn(): ...

    from taskflow.core.task import CallableKind

    assert classify_callable(async_fn) is CallableKind.ASYNC_FUNCTION
    assert classify_callable(sync_fn) is CallableKind.SYNC_FUNCTION
    assert classify_callable(AsyncCallable()) is CallableKind.ASYNC_CALLABLE_OBJECT
    assert classify_callable(SyncCallable()) is CallableKind.SYNC_CALLABLE_OBJECT
    assert classify_callable(functools.partial(async_fn)) is CallableKind.ASYNC_FUNCTION


async def test_async_function_runs_on_loop():
    executor = AsyncioExecutor()

    async def work(x: int) -> int:
        await asyncio.sleep(0.01)
        return x * 2

    outcome = await executor.execute(
        _definition(work), (21,), {}, _context(), timeout=2.0
    )
    assert outcome.status == "succeeded"
    assert outcome.result == 42


async def test_sync_function_never_blocks_the_loop():
    executor = AsyncioExecutor()

    def blocking() -> str:
        import time

        time.sleep(0.15)
        return "done"

    started = asyncio.get_running_loop().time()

    async def heartbeat() -> int:
        ticks = 0
        while asyncio.get_running_loop().time() - started < 0.05:
            ticks += 1
            await asyncio.sleep(0.005)
        return ticks

    outcome, ticks = await asyncio.gather(
        executor.execute(_definition(blocking), (), {}, _context()),
        heartbeat(),
    )
    assert outcome.result == "done"
    assert ticks > 0  # the loop kept running while the sync task blocked


async def test_functions_returning_awaitables_are_awaited():
    executor = AsyncioExecutor()

    def returns_awaitable():
        async def inner():
            return "awaited"

        return inner()

    outcome = await executor.execute(_definition(returns_awaitable), (), {}, _context())
    assert outcome.result == "awaited"


async def test_context_injection():
    executor = AsyncioExecutor()

    async def with_context(context: TaskContext) -> str:
        assert context is get_current_context()
        return context.task_name

    definition = _definition(with_context)
    outcome = await executor.execute(definition, (), {}, _context("e-ctx"))
    assert outcome.result == "demo"


async def test_timeout_enforced_on_async_tasks():
    executor = AsyncioExecutor()

    async def slow() -> str:
        await asyncio.sleep(5)
        return "never"

    outcome = await executor.execute(_definition(slow), (), {}, _context(), timeout=0.05)
    assert outcome.status == "timeout"
    assert isinstance(outcome.exception, TaskTimeoutError)


async def test_timeout_marks_thread_tasks_timed_out():
    executor = ThreadPoolExecutorAdapter(concurrency=2)
    await executor.start()
    try:
        def slow_sync() -> str:
            import time

            time.sleep(1.5)
            return "late"

        outcome = await executor.execute(_definition(slow_sync), (), {}, _context(), timeout=0.05)
        assert outcome.status == "timeout"
    finally:
        await executor.stop(grace=3.0)


async def test_cooperative_cancellation():
    executor = AsyncioExecutor()

    async def cancellable() -> str:
        try:
            await asyncio.sleep(5)
            return "never"
        except asyncio.CancelledError:
            raise

    context = _context()
    task = asyncio.create_task(
        executor.execute(_definition(cancellable), (), {}, context, timeout=10)
    )
    await asyncio.sleep(0.02)
    assert await executor.cancel_execution(context.execution_id)
    outcome = await task
    assert outcome.status == "cancelled"


async def test_abandon_execution_waits_for_the_attempt_to_unwind():
    executor = AsyncioExecutor()
    unwound = asyncio.Event()

    async def cleans_up() -> None:
        try:
            await asyncio.sleep(5)
        finally:
            await asyncio.sleep(0.02)
            unwound.set()

    context = _context()
    task = asyncio.create_task(executor.execute(_definition(cleans_up), (), {}, context))
    await asyncio.sleep(0.02)
    assert await executor.abandon_execution(context.execution_id, timeout=2)
    assert unwound.is_set()
    assert (await task).status == "cancelled"
    assert await executor.abandon_execution(context.execution_id, timeout=2)  # already gone


async def test_abandon_execution_reports_an_attempt_that_ignores_cancellation():
    executor = AsyncioExecutor()
    release = asyncio.Event()

    async def stubborn() -> str:
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            await release.wait()
        return "finished"

    context = _context()
    task = asyncio.create_task(executor.execute(_definition(stubborn), (), {}, context))
    await asyncio.sleep(0.02)
    assert not await executor.abandon_execution(context.execution_id, timeout=0.05)
    release.set()
    await task


@pytest.mark.parametrize("given_up", [False, True])
async def test_stop_does_not_wait_forever_for_an_attempt_that_ignores_cancellation(
    monkeypatch, given_up
):
    monkeypatch.setattr("taskflow.execution.base._UNWIND_TIMEOUT", 0.05)
    executor = AsyncioExecutor(concurrency=1)
    started, release = asyncio.Event(), asyncio.Event()

    async def stubborn() -> str:
        started.set()
        while not release.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await release.wait()
        return "finished"

    context = _context()
    task = asyncio.create_task(executor.execute(_definition(stubborn), (), {}, context))
    await started.wait()
    if given_up:
        assert not await executor.abandon_execution(context.execution_id, timeout=0.05)
    try:
        # An attempt given up before is not waited for again: the grace would show.
        await asyncio.wait_for(executor.stop(grace=3600 if given_up else 0), timeout=30)
        assert context.is_cancelled()
        assert executor.active_count == 1  # still running, and still reported
    finally:
        release.set()
    assert (await task).result == "finished"
    assert executor.active_count == 0
    assert not executor._abandoned


async def test_scheduler_stop_closes_backends_despite_a_stubborn_task(monkeypatch):
    monkeypatch.setattr("taskflow.execution.base._UNWIND_TIMEOUT", 0.05)
    # ``taskflow.worker`` is also the name of a decorator, so not by dotted path.
    monkeypatch.setattr(sys.modules[Worker.__module__], "_ABANDON_TIMEOUT", 0.05)
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    started, release, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    @scheduler.task(name="stubborn")
    async def stubborn() -> None:
        started.set()
        while not release.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await release.wait()

    close = scheduler.persistence.close

    async def observed_close() -> None:
        await close()
        closed.set()

    monkeypatch.setattr(scheduler.persistence, "close", observed_close)
    await scheduler.start()
    worker = Worker(scheduler=scheduler, poll_timeout=0.02)
    await worker.start()
    handle = await scheduler.enqueue("stubborn")
    await started.wait()
    try:
        await worker.stop(grace=0)
        # The worker has handed the task back; stopping changes nothing about it.
        invocation = await scheduler.persistence.get_invocation(handle.id)
        assert invocation.status is TaskState.QUEUED
        await asyncio.wait_for(scheduler.stop(grace=0), timeout=30)
        assert closed.is_set()
    finally:
        release.set()


async def test_thread_executor_runs_sync_functions():
    executor = ThreadPoolExecutorAdapter(concurrency=2)
    await executor.start()
    try:
        def work(x: int) -> int:
            return x + 1

        outcome = await executor.execute(_definition(work), (1,), {}, _context())
        assert outcome.result == 2
    finally:
        await executor.stop()


async def test_process_executor_runs_picklable_functions():
    executor = ProcessPoolExecutorAdapter(concurrency=1)
    await executor.start()
    try:
        definition = _definition(square, execution_mode="process")
        outcome = await executor.execute(definition, (6,), {}, _context(), timeout=10)
        assert outcome.status == "succeeded"
        assert outcome.result == 36
    finally:
        await executor.stop(grace=3.0)


async def test_concurrency_semaphore():
    executor = AsyncioExecutor(concurrency=2)
    active = 0
    peak = 0

    async def track() -> int:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.03)
        active -= 1
        return 1

    definition = _definition(track)
    outcomes = await asyncio.gather(
        *[executor.execute(definition, (), {}, _context(f"e{i}")) for i in range(6)]
    )
    assert all(o.status == "succeeded" for o in outcomes)
    assert peak <= 2
