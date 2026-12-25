"""End-to-end tests on the Redis backend: results through a real Scheduler."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import fake_redis_client, live_redis_client
from tests.fixtures.helpers import Sandbox, fast_config
from tests.fixtures.typed_args import TYPED_VALUES, describe

from taskflow import Scheduler, task
from taskflow.exceptions import TaskCancelledError, TaskExecutionError, TaskTimeoutError


@task()
async def add(a: int, b: int) -> int:
    return a + b


@task()
async def fail() -> None:
    raise ValueError("boom")


@task(timeout=0.1)
async def too_slow() -> None:
    await asyncio.sleep(5)


received: list = []
failures = 0


@task(retries=1, retry_delay=0.01)
async def typed(*args, **kwargs) -> None:
    global failures
    received.append((args, kwargs))
    if failures:
        failures -= 1
        raise ValueError("boom")


@pytest.fixture(params=["redis", pytest.param("redis-live", marks=pytest.mark.redis)])
async def scheduler(request):
    from taskflow.backends.redis import (
        RedisCoordination,
        RedisPersistence,
        RedisQueue,
        RedisResultStore,
    )

    def build(client, prefix: str) -> Scheduler:
        scheduler = Scheduler(
            config=fast_config(builtin_worker=False),
            queue=RedisQueue(client=client, prefix=prefix),
            persistence=RedisPersistence(client=client, prefix=prefix),
            results=RedisResultStore(client=client, prefix=prefix),
            coordination=RedisCoordination(client=client, prefix=prefix),
        )
        for definition in (add, fail, too_slow, typed):
            scheduler.register(definition)
        return scheduler

    if request.param == "redis":
        yield build(fake_redis_client(), "taskflow")
        return
    async with live_redis_client() as (client, prefix):
        yield build(client, prefix)


async def test_redis_result_is_returned(scheduler):
    async with Sandbox(scheduler=scheduler) as sandbox:
        handle = await sandbox.scheduler.enqueue(add, 20, 22)
        assert await handle.result(timeout=10) == 42


async def test_redis_task_error_is_raised_with_its_details(scheduler):
    async with Sandbox(scheduler=scheduler) as sandbox:
        handle = await sandbox.scheduler.enqueue(fail)
        with pytest.raises(TaskExecutionError, match="boom") as caught:
            await handle.result(timeout=10)
        assert caught.value.exc_type_name == "ValueError"
        assert "boom" in caught.value.traceback


async def test_redis_timeout_and_cancellation_are_raised(scheduler):
    async with Sandbox(scheduler=scheduler) as sandbox:
        handle = await sandbox.scheduler.enqueue(too_slow)
        with pytest.raises(TaskTimeoutError):
            await handle.result(timeout=10)
        pending = await sandbox.scheduler.enqueue(add, 1, 2, delay=60)
        assert await pending.cancel()
        with pytest.raises(TaskCancelledError):
            await pending.result(timeout=10)


@pytest.fixture
def fail_times():
    """Clear what ``typed`` received and make its next runs fail."""

    def set_failures(count: int) -> None:
        global failures
        failures = count

    received.clear()
    set_failures(0)
    yield set_failures
    set_failures(0)


def assert_received(count: int, **changed) -> None:
    assert len(received) == count
    args, kwargs = received[-1]
    assert describe(args) == describe(tuple(TYPED_VALUES.values()))
    assert describe(kwargs) == describe({**TYPED_VALUES, **changed})


async def test_redis_task_gets_its_argument_types_on_every_attempt(scheduler, fail_times):
    fail_times(1)
    async with Sandbox(scheduler=scheduler) as sandbox:
        handle = await sandbox.scheduler.enqueue(typed, *TYPED_VALUES.values(), **TYPED_VALUES)
        await handle.result(timeout=10)
    assert len(received) == 2
    assert describe(received[0]) == describe(received[1])
    assert_received(2)


async def test_redis_dead_letter_retry_keeps_argument_types(scheduler, fail_times):
    async def dead_lettered() -> bool:
        return bool((await scheduler.list_dead_letters()).items)

    fail_times(2)
    async with Sandbox(scheduler=scheduler) as sandbox:
        handle = await sandbox.scheduler.enqueue(typed, *TYPED_VALUES.values(), **TYPED_VALUES)
        with pytest.raises(TaskExecutionError):
            await handle.result(timeout=10)
        await sandbox.wait_for(dead_lettered)  # written after the failure is visible
        dead = (await sandbox.scheduler.list_dead_letters()).items[0]
        changed = {"date": TYPED_VALUES["datetime"], "tuple": (b"new", 3), "decimal": "text now"}
        retried = await sandbox.scheduler.retry_dead_letter(dead.id, kwargs_override=changed)
        await retried.result(timeout=10)
    assert_received(3, **changed)


@pytest.mark.parametrize("kind", ["interval", "once"])
async def test_redis_fired_schedule_keeps_argument_types(scheduler, fail_times, kind):
    async def ran() -> bool:
        return bool(received)

    async with Sandbox(scheduler=scheduler) as sandbox:
        args = tuple(TYPED_VALUES.values())
        if kind == "interval":
            await sandbox.scheduler.schedule_interval(
                typed, every=0.1, max_runs=1, args=args, kwargs=TYPED_VALUES
            )
        else:
            run_at = datetime.now(tz=UTC) + timedelta(seconds=1)
            await sandbox.scheduler.schedule_once(typed, *args, run_at=run_at, **TYPED_VALUES)
        await sandbox.wait_for(ran)
    assert_received(1)
