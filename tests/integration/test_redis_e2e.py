"""End-to-end tests on the Redis backend: results through a real Scheduler."""

import asyncio

import pytest
from tests.contract.services import fake_redis_client, live_redis_client
from tests.fixtures.helpers import Sandbox, fast_config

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
        for definition in (add, fail, too_slow):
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
