"""End-to-end tests on the in-memory backend."""

import asyncio

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.exceptions import TaskCancelledError, TaskExecutionError, TaskTimeoutError


@task(queue="default", retries=1)
async def add(a: int, b: int) -> int:
    return a + b


@task(name="reports.generate", queue="reports")
async def generate(report_id: int) -> dict:
    return {"report_id": report_id, "rows": 42}


@pytest.fixture(autouse=True)
def _register_module_tasks(memory_sandbox):
    """Module-level tasks must be registered explicitly with each scheduler."""
    memory_sandbox.scheduler.register(add)
    memory_sandbox.scheduler.register(generate)


async def test_enqueue_result_roundtrip(memory_sandbox):
    handle = await memory_sandbox.scheduler.enqueue(add, 2, b=40)
    result = await handle.result(timeout=5)
    assert result == 42
    assert await handle.succeeded()


async def test_kwargs_and_named_tasks(memory_sandbox):
    """Enqueue by registered name resolves the task and routes to its queue.

    'reports.generate' is pinned to the reports queue; full execution across
    queues is covered by test_named_task_on_pinned_queue.
    """
    scheduler = memory_sandbox.scheduler
    handle = await scheduler.enqueue("reports.generate", report_id=7)
    info = await handle.info()
    assert info["queue"] == "reports"
    assert await handle.cancel()  # no worker consumes 'reports' here


async def test_delayed_execution(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    import time

    started = time.monotonic()
    handle = await scheduler.enqueue(add, 1, 2, delay=0.3)
    await handle.result(timeout=5)
    assert time.monotonic() - started >= 0.25


async def test_multiple_tasks_in_parallel(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    handles = [await scheduler.enqueue(add, i, i) for i in range(20)]
    results = [await handle.result(timeout=10) for handle in handles]
    assert results == [i * 2 for i in range(20)]


async def test_failure_raises_original_message(memory_sandbox):
    @task()
    async def explode():
        raise ValueError("boom")

    memory_sandbox.scheduler.register(explode)
    handle = await memory_sandbox.scheduler.enqueue(explode)
    with pytest.raises(TaskExecutionError, match="boom"):
        await handle.result(timeout=5)
    info = await handle.info()
    assert info["status"] == "failed"
    assert "ValueError" in info["last_error"]


async def test_retry_then_success(memory_sandbox):
    attempts = {"count": 0}

    @task(retries=2, retry_backoff="fixed", retry_initial_delay=0.05, retry_jitter=False)
    async def flaky():
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise RuntimeError("first attempt fails")
        return "recovered"

    memory_sandbox.scheduler.register(flaky)
    handle = await memory_sandbox.scheduler.enqueue(flaky)
    assert await handle.result(timeout=5) == "recovered"
    assert attempts["count"] == 2
    history = await memory_sandbox.scheduler.get_execution_history(handle.id)
    assert history.total == 2


async def test_timeout_marks_task_timed_out(memory_sandbox):
    @task(timeout=0.1)
    async def slow():
        await asyncio.sleep(3)
        return "late"

    memory_sandbox.scheduler.register(slow)
    handle = await memory_sandbox.scheduler.enqueue(slow)
    from taskflow.core.states import TaskState

    async def check():
        return (await handle.status()) is TaskState.TIMED_OUT

    await memory_sandbox.wait_for(check, timeout=5)
    with pytest.raises((TaskTimeoutError, TaskExecutionError)):
        await handle.result(timeout=1)


async def test_cancel_pending_task(memory_sandbox):
    @task()
    async def never_seen():  # pragma: no cover
        return 1

    scheduler = memory_sandbox.scheduler
    scheduler.register(never_seen)
    # queue a delayed task so it stays pending
    handle = await scheduler.enqueue(never_seen, delay=10)
    assert await handle.cancel()
    assert await handle.status() == "cancelled"
    with pytest.raises(TaskCancelledError):
        await handle.result(timeout=1)


async def test_cancel_running_task_cooperatively(memory_sandbox):
    started = asyncio.Event()

    @task()
    async def long_running():
        started.set()
        await asyncio.sleep(30)
        return "never"

    memory_sandbox.scheduler.register(long_running)
    handle = await memory_sandbox.scheduler.enqueue(long_running)
    await asyncio.wait_for(started.wait(), timeout=5)
    assert await handle.cancel()
    from taskflow.core.states import TaskState

    async def check():
        return (await handle.status()) is TaskState.CANCELLED

    await memory_sandbox.wait_for(check, timeout=5)


async def test_wait_and_poll_results(memory_sandbox):
    handle = await memory_sandbox.scheduler.enqueue(add, 10, 5)
    state = await handle.wait(timeout=5)
    assert state.value == "succeeded"
    assert await handle.result(timeout=1) == 15


async def test_admin_listing_and_filters(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    done = [await scheduler.enqueue(add, i, 0) for i in range(3)]
    await scheduler.enqueue(generate, report_id=1)
    for handle in done:
        await handle.result(timeout=5)
    page = await scheduler.list_tasks(task_name=add.__taskflow_definition__.name, status="succeeded")
    assert page.total >= 3
    page_all = await scheduler.list_tasks(limit=100)
    assert page_all.total >= 4


async def test_dead_letter_after_retry_exhaustion(memory_sandbox):
    @task(retries=1, retry_backoff="fixed", retry_initial_delay=0.05, retry_jitter=False)
    async def hopeless():
        raise RuntimeError("always fails")

    memory_sandbox.scheduler.register(hopeless)
    handle = await memory_sandbox.scheduler.enqueue(hopeless)
    from taskflow.core.states import TaskState

    await memory_sandbox.wait_for(
        lambda: _status_is(memory_sandbox.scheduler, handle.id, TaskState.FAILED), timeout=5
    )
    page = await memory_sandbox.scheduler.list_dead_letters()
    assert page.total == 1
    dead = page.items[0]
    assert dead.invocation_id == handle.id
    assert "always fails" in dead.error


async def _status_is(scheduler, invocation_id, state):

    try:
        return (await scheduler.handle_status(invocation_id)) is state
    except Exception:
        return False


async def test_manual_retry_of_failed_task(memory_sandbox):
    attempts = {"count": 0}

    @task(retries=0)
    async def conditional():
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("first fails")
        return "second works"

    memory_sandbox.scheduler.register(conditional)
    handle = await memory_sandbox.scheduler.enqueue(conditional)
    from taskflow.core.states import TaskState

    await memory_sandbox.wait_for(
        lambda: _status_is(memory_sandbox.scheduler, handle.id, TaskState.FAILED), timeout=5
    )
    retry_handle = await memory_sandbox.scheduler.retry_task(handle.id)
    assert await retry_handle.result(timeout=5) == "second works"
    assert attempts["count"] == 2


async def test_named_task_on_pinned_queue():
    """Tasks pinned to a non-default queue need a worker subscribed to it."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(generate)
    async with Sandbox(scheduler=scheduler, queues=("default", "reports")) as sandbox:
        handle = await sandbox.scheduler.enqueue("reports.generate", report_id=7)
        assert (await handle.result(timeout=10))["rows"] == 42


async def test_queue_routing(memory_sandbox):
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False),
        routing={"reports.*": "reports"},
    )
    scheduler.register(generate)
    async with Sandbox(scheduler=scheduler, queues=("default", "reports")) as sandbox:
        handle = await sandbox.scheduler.enqueue(generate, report_id=9)
        info = await handle.info()
        assert info["queue"] == "reports"
        assert await handle.result(timeout=5) == {"report_id": 9, "rows": 42}
