"""Regression tests for the worker/execution hot-path optimizations.

These pin the *semantics* that the performance changes must preserve:
context injection, timeout and cancellation classification, middleware hook
dispatch, lifecycle events and result persistence.
"""

import asyncio

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow.core.context import TaskContext
from taskflow.core.states import TaskState
from taskflow.core.task import TaskDefinition
from taskflow.events.events import TaskStarted, TaskSucceeded
from taskflow.execution.asyncio_executor import AsyncioExecutor
from taskflow.execution.executor import wants_context
from taskflow.execution.timeout import run_callable_with_deadline


def _context(execution_id: str = "e1") -> TaskContext:
    return TaskContext(
        task_id="t1",
        task_name="demo",
        invocation_id="i1",
        execution_id=execution_id,
        attempt=1,
        queue="default",
        worker_id="w1",
        _cancel_event=asyncio.Event(),
    )


# --------------------------------------------------------------------- #
# wants_context memoization
# --------------------------------------------------------------------- #
async def test_wants_context_cache_matches_signature_scan():
    async def plain() -> int:
        return 1

    async def named_context(context) -> int:
        return 2

    async def annotated(value: TaskContext) -> int:
        return 3

    plain_definition = TaskDefinition(func=plain, name="reg.plain")
    named_definition = TaskDefinition(func=named_context, name="reg.named")
    annotated_definition = TaskDefinition(func=annotated, name="reg.annotated")

    assert wants_context(plain_definition) is False
    assert wants_context(named_definition) is True
    assert wants_context(annotated_definition) is True
    # Cached answers stay stable and per-definition.
    assert wants_context(named_definition) is True
    assert wants_context(plain_definition) is False


async def test_wants_context_cache_stays_correct_after_eviction():
    async def plain() -> int:
        return 1

    first = TaskDefinition(func=plain, name="reg.first")
    assert wants_context(first) is False
    # Exceed the bounded cache size, forcing an eviction/clear.
    for index in range(1030):
        wants_context(TaskDefinition(func=plain, name=f"reg.fill.{index}"))
    assert wants_context(first) is False


# --------------------------------------------------------------------- #
# Executor context injection
# --------------------------------------------------------------------- #
async def test_executor_injects_context_without_mutating_kwargs():
    executor = AsyncioExecutor()
    captured = {}

    async def with_context(context, flag):
        captured["context"] = context
        captured["flag"] = flag
        return "ok"

    definition = TaskDefinition(func=with_context, name="reg.inject")
    kwargs = {"flag": 1}
    context = _context("e-inject")

    outcome = await executor.execute(definition, (), kwargs, context)

    assert outcome.status == "succeeded" and outcome.result == "ok"
    assert kwargs == {"flag": 1}  # caller's mapping untouched
    assert captured == {"context": context, "flag": 1}


async def test_executor_rejects_manual_context_kwarg():
    executor = AsyncioExecutor()

    async def with_context(context):
        return 1

    definition = TaskDefinition(func=with_context, name="reg.manual")
    with pytest.raises(ValueError, match="injected automatically"):
        await executor.execute(definition, (), {"context": object()}, _context())


# --------------------------------------------------------------------- #
# Deadline fast path: success / failure / timeout / cancellation
# --------------------------------------------------------------------- #
async def test_run_async_classifies_success_and_failure():
    context = _context()

    async def ok() -> int:
        return 42

    async def boom() -> int:
        raise ValueError("nope")

    outcome = await run_callable_with_deadline(lambda: ok(), context=context, timeout=None, kind="async")
    assert outcome.status == "succeeded" and outcome.result == 42 and outcome.duration >= 0

    outcome = await run_callable_with_deadline(lambda: boom(), context=context, timeout=None, kind="async")
    assert outcome.status == "failed"
    assert isinstance(outcome.exception, ValueError)


async def test_run_async_accepts_non_awaitable_results():
    context = _context()
    outcome = await run_callable_with_deadline(lambda: 7, context=context, timeout=None, kind="async")
    assert outcome.status == "succeeded" and outcome.result == 7


async def test_run_async_still_enforces_timeout():
    context = _context()

    async def slow() -> str:
        await asyncio.sleep(5)
        return "never"

    outcome = await run_callable_with_deadline(lambda: slow(), context=context, timeout=0.02, kind="async")
    assert outcome.status == "timeout"
    from taskflow.exceptions import TaskTimeoutError

    assert isinstance(outcome.exception, TaskTimeoutError)


async def test_run_async_still_propagates_plain_cancellation():
    context = _context()

    async def slow() -> str:
        await asyncio.sleep(5)
        return "never"

    task = asyncio.create_task(
        run_callable_with_deadline(lambda: slow(), context=context, timeout=None, kind="async")
    )
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# --------------------------------------------------------------------- #
# Worker behaviour
# --------------------------------------------------------------------- #
async def test_worker_success_path_persists_result_and_state(memory_sandbox):
    sandbox = memory_sandbox
    handle = await sandbox.scheduler.enqueue(_registered_task(sandbox.scheduler), 3)
    assert await handle.result(timeout=10) == 6

    invocation = await sandbox.scheduler.persistence.get_invocation(handle.id)
    assert invocation.status is TaskState.SUCCEEDED
    record = await sandbox.scheduler.results.get_result(handle.id)
    assert record is not None and record.result_type == "return"


async def test_worker_emits_lifecycle_events(memory_sandbox):
    started: list = []
    succeeded: list = []
    memory_sandbox.scheduler.on(TaskStarted, started.append)
    memory_sandbox.scheduler.on(TaskSucceeded, succeeded.append)

    handle = await memory_sandbox.scheduler.enqueue(_registered_task(memory_sandbox.scheduler), 5)
    assert await handle.result(timeout=10) == 10
    await _until(lambda: succeeded)

    assert len(started) == 1 and started[0].invocation_id == handle.id
    assert len(succeeded) == 1 and succeeded[0].invocation_id == handle.id


async def test_worker_runs_middleware_hooks_when_registered(memory_sandbox):
    calls: list[str] = []

    class Recording:
        priority = 50
        enabled = True

        async def before_execution(self, context, definition):
            calls.append("before")

        async def after_execution(self, context, definition, result):
            calls.append("after")

    memory_sandbox.scheduler.middlewares.add_global(Recording())
    handle = await memory_sandbox.scheduler.enqueue(_registered_task(memory_sandbox.scheduler), 1)
    assert await handle.result(timeout=10) == 2
    await _until(lambda: "after" in calls)
    assert calls == ["before", "after"]


async def test_worker_skips_middleware_dispatch_when_none_registered():
    scheduler = _scheduler_without_middlewares()
    calls: list[str] = []

    async def spy(*args, **kwargs):
        calls.append("called")

    scheduler.middlewares.run_before_execution = spy
    scheduler.middlewares.run_after_execution = spy
    async with Sandbox(scheduler=scheduler, concurrency=4) as sandbox:
        handle = await sandbox.scheduler.enqueue(_registered_task(sandbox.scheduler), 4)
        assert await handle.result(timeout=10) == 8
        await asyncio.sleep(0.01)
    assert calls == []


async def test_save_result_with_known_definition_matches_lookup():
    from taskflow.worker.worker import Worker

    scheduler = _scheduler_without_middlewares()
    async with Sandbox(scheduler=scheduler, worker=False) as sandbox:
        handle = await sandbox.scheduler.enqueue(_registered_task(sandbox.scheduler), 1)
        invocation = await sandbox.scheduler.persistence.get_invocation(handle.id)
        worker = Worker(scheduler=sandbox.scheduler, queues=("default",))

        await worker._save_result(invocation, "return", 9, None)
        looked_up = await sandbox.scheduler.results.get_result(invocation.id)
        await worker._save_result(
            invocation, "return", 9, None, definition=sandbox.scheduler.registry.get("reg.work")
        )
        passed_definition = await sandbox.scheduler.results.get_result(invocation.id)

    assert looked_up.payload == passed_definition.payload
    assert looked_up.format == passed_definition.format
    assert looked_up.result_type == passed_definition.result_type


# --------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------- #
def _registered_task(scheduler):
    from taskflow import task

    @task(name="reg.work")
    async def work(n: int) -> int:
        return n * 2

    if scheduler.registry.get_or_none("reg.work") is None:
        scheduler.register(work)
    return "reg.work"


def _scheduler_without_middlewares():
    from taskflow import Scheduler

    return Scheduler(config=fast_config(metrics_enabled=False, builtin_worker=False))


async def _until(predicate, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not met")
        await asyncio.sleep(0.005)
