"""Tests for the public ergonomics layer (handles, context, shortcuts)."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

import taskflow
from taskflow import (
    Scheduler,
    TaskContext,
    TaskExecutionError,
    as_completed,
    gather,
    managed,
    run_task,
    task,
    wait_all,
)
from taskflow.core.states import TaskState


@task()
async def add(a: int, b: int) -> int:
    return a + b


@task()
async def fail_fast() -> int:
    raise ValueError("boom")


@task()
async def sleepy(seconds: float, value: str) -> str:
    await asyncio.sleep(seconds)
    return value


@pytest.fixture
def scheduler(memory_sandbox):
    """The in-memory scheduler with this module's tasks registered."""
    for fn in (add, fail_fast, sleepy):
        memory_sandbox.scheduler.register(fn)
    return memory_sandbox.scheduler


def make_context(**overrides: Any) -> TaskContext:
    values: dict[str, Any] = dict(
        task_id="t-1",
        task_name="demo.task",
        invocation_id="inv-1",
        execution_id="exec-1",
        attempt=2,
        queue="default",
        worker_id="w-1",
        correlation_id="corr-1",
        tenant="acme",
    )
    values.update(overrides)
    return TaskContext(**values)


# --------------------------------------------------------------------- #
# TaskHandle ergonomics
# --------------------------------------------------------------------- #
async def test_awaiting_handle_returns_result(scheduler: Scheduler) -> None:
    handle = await scheduler.enqueue(add, 2, b=40)
    assert await handle == 42


async def test_awaiting_handle_reraises_failure(scheduler: Scheduler) -> None:
    handle = await scheduler.enqueue(fail_fast)
    with pytest.raises(TaskExecutionError, match="boom"):
        await handle


async def test_handle_map_transforms_result(scheduler: Scheduler) -> None:
    handle = await scheduler.enqueue(add, 2, 3)
    assert await handle.map(lambda value: value * 10) == 50


async def test_handle_done_tracks_settled_state(scheduler: Scheduler) -> None:
    handle = await scheduler.enqueue(sleepy, 0.0, "later", delay=10)
    assert not await handle.done()
    assert await handle.cancel()
    assert await handle.done()


# --------------------------------------------------------------------- #
# shortcuts: gather / as_completed / wait_all
# --------------------------------------------------------------------- #
async def test_gather_preserves_input_order(scheduler: Scheduler) -> None:
    handles = [
        await scheduler.enqueue(sleepy, 0.05 * (3 - index), str(index)) for index in range(3)
    ]
    assert await gather(*handles) == ["0", "1", "2"]


async def test_gather_empty_is_empty() -> None:
    assert await gather() == []


async def test_gather_return_exceptions_collects_failures(scheduler: Scheduler) -> None:
    ok = await scheduler.enqueue(add, 1, 2)
    bad = await scheduler.enqueue(fail_fast)
    results = await gather(ok, bad, return_exceptions=True)
    assert results[0] == 3
    assert isinstance(results[1], TaskExecutionError)


async def test_gather_propagates_first_failure(scheduler: Scheduler) -> None:
    ok = await scheduler.enqueue(add, 1, 2)
    bad = await scheduler.enqueue(fail_fast)
    with pytest.raises(TaskExecutionError, match="boom"):
        await gather(ok, bad)


async def test_as_completed_yields_in_completion_order(scheduler: Scheduler) -> None:
    slow = await scheduler.enqueue(sleepy, 0.4, "slow")
    fast = await scheduler.enqueue(sleepy, 0.01, "fast")
    seen = [value async for _handle, value in as_completed(slow, fast)]
    assert seen == ["fast", "slow"]


async def test_as_completed_return_exceptions(scheduler: Scheduler) -> None:
    bad = await scheduler.enqueue(fail_fast)
    ok = await scheduler.enqueue(add, 20, 22)
    seen = {handle.id: value async for handle, value in as_completed(bad, ok, return_exceptions=True)}
    assert isinstance(seen[bad.id], TaskExecutionError)
    assert seen[ok.id] == 42


async def test_wait_all_returns_states_in_order(scheduler: Scheduler) -> None:
    ok = await scheduler.enqueue(add, 1, 2)
    bad = await scheduler.enqueue(fail_fast)
    states = await wait_all(ok, bad)
    assert states == [TaskState.SUCCEEDED, TaskState.FAILED]


# --------------------------------------------------------------------- #
# shortcuts: managed / run_task
# --------------------------------------------------------------------- #
async def test_managed_scopes_scheduler_lifecycle() -> None:
    async with managed() as scheduler:
        scheduler.register(add)
        assert await run_task(scheduler, add, 20, 22) == 42
        assert await run_task(scheduler, add, 1, 2, result_timeout=5) == 3
    with pytest.raises(taskflow.ConfigurationError):
        await scheduler.enqueue(add, 1, 2)


async def test_managed_stops_scheduler_on_exception() -> None:
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    with pytest.raises(RuntimeError, match="boom"):
        async with managed(scheduler):
            raise RuntimeError("boom")
    with pytest.raises(taskflow.ConfigurationError):
        await scheduler.enqueue(add, 1, 2)


# --------------------------------------------------------------------- #
# TaskContext ergonomics
# --------------------------------------------------------------------- #
def test_log_fields_include_identity_and_optional_fields() -> None:
    fields = make_context().log_fields()
    assert fields["task_name"] == "demo.task"
    assert fields["invocation_id"] == "inv-1"
    assert fields["attempt"] == 2
    assert fields["correlation_id"] == "corr-1"
    assert fields["tenant"] == "acme"
    assert "workflow_id" not in fields


def test_structured_logging_attaches_context(caplog: pytest.LogCaptureFixture) -> None:
    context = make_context()
    with caplog.at_level(logging.INFO, logger="taskflow.task"):
        context.info("rows imported", count=42)
    record = caplog.records[-1]
    assert record.getMessage() == "rows imported"
    assert record.taskflow["task_name"] == "demo.task"
    assert record.taskflow["attempt"] == 2
    assert record.taskflow["count"] == 42


def test_structured_logging_through_logger_adapter(caplog: pytest.LogCaptureFixture) -> None:
    adapter = logging.LoggerAdapter(logging.getLogger("taskflow.task"), {"worker": "w-9"})
    context = make_context(logger=adapter)
    with caplog.at_level(logging.WARNING, logger="taskflow.task"):
        context.warning("slow step", seconds=3)
    record = caplog.records[-1]
    assert record.taskflow["seconds"] == 3
    assert record.worker == "w-9"


def test_deadline_accessors() -> None:
    now = datetime.now(tz=UTC)
    context = make_context(
        started_time=now - timedelta(seconds=1),
        deadline=now + timedelta(seconds=5),
    )
    assert context.has_deadline
    assert not context.deadline_exceeded
    assert context.remaining_time is not None and context.remaining_time > 0

    expired = make_context(deadline=now - timedelta(seconds=1))
    assert expired.has_deadline
    assert expired.deadline_exceeded
    assert not make_context().has_deadline


def test_retry_and_elapsed_accessors() -> None:
    started = datetime.now(tz=UTC) - timedelta(seconds=0.5)
    context = make_context(attempt=1, started_time=started)
    assert not context.is_retry
    assert context.elapsed() is not None and context.elapsed() >= 0.4

    assert make_context(attempt=3).is_retry
    assert make_context().elapsed() is None


# --------------------------------------------------------------------- #
# Public exports
# --------------------------------------------------------------------- #
def test_new_names_are_exported() -> None:
    names = ("as_completed", "gather", "managed", "run_task", "wait_all")
    for name in names:
        assert name in taskflow.__all__
        assert callable(getattr(taskflow, name))
