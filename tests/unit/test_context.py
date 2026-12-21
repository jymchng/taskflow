"""TaskContext tests."""

import asyncio

import pytest

from taskflow.core.context import TaskContext, get_current_context, set_current_context
from taskflow.exceptions import TaskCancelledError


def test_get_current_context_outside_task_raises():
    with pytest.raises(RuntimeError, match="no taskflow TaskContext"):
        get_current_context()


async def test_ambient_context_available_inside_execution():
    context = TaskContext(
        task_id="t", task_name="demo", invocation_id="i", execution_id="e",
        attempt=1, queue="default", worker_id="w",
    )
    token = set_current_context(context)
    try:
        assert get_current_context() is context

        async def nested():
            return get_current_context().task_name

        assert await nested() == "demo"
    finally:
        from taskflow.core.context import reset_current_context

        reset_current_context(token)


def test_cancellation_flag_and_check():
    import asyncio as _asyncio

    context = TaskContext(
        task_id="t", task_name="demo", invocation_id="i", execution_id="e",
        attempt=1, queue="default", worker_id="w", _cancel_event=_asyncio.Event(),
    )
    context.check_cancelled()  # no-op
    context.request_cancellation()
    assert context.is_cancelled()
    with pytest.raises(TaskCancelledError):
        context.check_cancelled()


async def test_wait_cancelled_event():
    import asyncio as _asyncio

    context = TaskContext(
        task_id="t", task_name="demo", invocation_id="i", execution_id="e",
        attempt=1, queue="default", worker_id="w", _cancel_event=_asyncio.Event(),
    )
    waiter = asyncio.create_task(context.wait_cancelled())
    await _asyncio.sleep(0.01)
    context.request_cancellation()
    await _asyncio.wait_for(waiter, timeout=1)


def test_injection_detection_helpers():
    from taskflow.core.task import TaskDefinition

    async def explicit(context: TaskContext): ...

    async def by_name(context): ...

    async def no_context(): ...

    assert TaskDefinition(func=explicit, name="a")._wants_context()
    assert TaskDefinition(func=by_name, name="b")._wants_context()
    assert not TaskDefinition(func=no_context, name="c")._wants_context()


def test_remaining_time():
    import time as _time
    from datetime import UTC, datetime

    context = TaskContext(
        task_id="t", task_name="demo", invocation_id="i", execution_id="e",
        attempt=1, queue="default", worker_id="w",
        started_time=datetime.fromtimestamp(_time.time(), tz=UTC),
        deadline=datetime.fromtimestamp(_time.time() + 1.0, tz=UTC),
    )
    remaining = context.remaining_time
    assert remaining is not None and 0 <= remaining <= 1.0
