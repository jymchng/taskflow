"""A redelivered message must survive while its invocation record is RUNNING.

The queue lease and the execution record expire independently, so a message can
come back before recovery has moved the record out of RUNNING. Acking it then
would leave the invocation without any message to run it.
"""

import asyncio
import contextlib

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow._utils import new_id, utcnow
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.core.messages import TaskMessage
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.worker.worker import Worker


@pytest.fixture(params=["memory", "sqlite"])
async def scheduler(request, tmp_path):
    backends = {}
    if request.param == "sqlite":
        path = tmp_path / "redelivery.sqlite3"
        backends = {
            "queue": SQLiteQueue(path),
            "persistence": SQLitePersistence(path),
            "results": SQLiteResultStore(path),
            "coordination": SQLiteCoordination(path),
        }
    instance = Scheduler(
        # Slower than the queue lease below, so a crashed worker's message is
        # always redelivered before recovery reaches its invocation record.
        config=fast_config(builtin_worker=False, queue_recovery_interval=1.0),
        **backends,
    )
    await instance.start()
    yield instance
    await instance.stop(grace=0)


@contextlib.asynccontextmanager
async def running_worker(scheduler, name, **options):
    options = {"lease_seconds": 10.0, "poll_timeout": 0.02, "heartbeat_interval": 1.0, **options}
    worker = Worker(scheduler=scheduler, name=name, **options)
    await worker.start()
    try:
        yield worker
    finally:
        await worker.stop(grace=0)


async def eventually(predicate, *, timeout=5.0):
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(0.01)


def duplicate_of(invocation_id, task_name):
    return TaskMessage(
        id=new_id("msg"),
        invocation_id=invocation_id,
        task_name=task_name,
        queue="default",
        payload=b"{}",
        created_at=utcnow(),
    )


async def crash(worker):
    """Stop everything a dead process stops; no handback, no lease renewal."""
    worker._loop_task.cancel()
    await asyncio.gather(worker._loop_task, return_exceptions=True)
    await worker._heartbeat.stop()


async def test_crash_while_running_is_redelivered(scheduler):
    starts = []
    started = asyncio.Event()

    @task(name="redelivery.crash")
    async def body() -> str:
        starts.append(1)
        started.set()
        if len(starts) == 1:
            await asyncio.Event().wait()  # died here: never returns
        return "recovered"

    scheduler.register(body)
    async with running_worker(scheduler, "a", lease_seconds=0.5) as dead:
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started.wait(), 5)
        await crash(dead)
        async with running_worker(scheduler, "b", lease_seconds=1.0):
            assert await handle.result(timeout=6) == "recovered"
    assert len(starts) == 2


async def test_drain_hands_running_task_to_next_worker(scheduler):
    events = []
    started = asyncio.Event()

    @task(name="redelivery.drain")
    async def body() -> str:
        attempt = sum(event == "start" for event in events)
        events.append("start")
        started.set()
        if attempt == 0:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(0.05)  # slow cleanup must finish first
                events.append("unwound")
                raise
        # Outlive the drained attempt's lease: recovery must not touch us.
        await asyncio.sleep(1.2)
        return "handed over"

    scheduler.register(body)
    async with (
        running_worker(scheduler, "b", queues=("idle",)),
        running_worker(scheduler, "a", lease_seconds=0.5) as draining,
    ):
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started.wait(), 5)
        await draining.stop(grace=0.05)

        record = await scheduler.persistence.get_invocation(handle.id)
        assert record.status is TaskState.QUEUED
        history = await scheduler.persistence.get_execution_history(handle.id)
        assert [item.status for item in history.items] == [ExecutionStatus.ABANDONED]

        async with running_worker(scheduler, "c") as successor:
            assert await handle.result(timeout=5) == "handed over"
            assert successor.counts["skipped_stale"] == 0
    assert events == ["start", "unwound", "start"]


async def test_live_owner_is_not_robbed_by_a_duplicate(scheduler):
    starts = []
    started, finish = asyncio.Event(), asyncio.Event()

    @task(name="redelivery.live")
    async def body() -> str:
        starts.append(1)
        started.set()
        await finish.wait()
        return "owner"

    scheduler.register(body)
    async with running_worker(scheduler, "a", concurrency=1) as owner:
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started.wait(), 5)
        async with running_worker(scheduler, "b", lease_seconds=0.4) as other:
            await scheduler.queue.enqueue(duplicate_of(handle.id, "redelivery.live"))

            async def deferred_twice():
                return other.counts["deferred"] >= 2

            await eventually(deferred_twice)
            record = await scheduler.persistence.get_invocation(handle.id)
            assert (record.status, record.worker_id) == (TaskState.RUNNING, owner.id)

            finish.set()
            assert await handle.result(timeout=5) == "owner"

            async def duplicate_acked():
                stale = other.counts["skipped_stale"] + owner.counts["skipped_stale"]
                depths = await scheduler.queue.depths(["default"])
                return stale == 1 and depths["default"] == 0

            await eventually(duplicate_acked)
    assert len(starts) == 1


@pytest.mark.parametrize("path", ["unknown_task", "queue_wait_expired"])
async def test_early_exits_keep_the_message_of_a_running_invocation(scheduler, path):
    """Paths that settle a message before the claim obey the same rule."""

    @task(name="redelivery.early", queue_wait_timeout=0.01)
    async def body() -> None: ...

    scheduler.register(body)
    handle = await scheduler.enqueue(body)
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=2.0, lease_seconds=10)
    for target, source in (
        (TaskState.CLAIMED, TaskState.QUEUED),
        (TaskState.RUNNING, TaskState.CLAIMED),
    ):
        assert await scheduler.persistence.transition_invocation(
            handle.id, to_status=target, expected_from=frozenset({source}), worker_id="other"
        )
    if path == "unknown_task":
        claimed.message.task_name = "redelivery.missing"
    await asyncio.sleep(0.02)

    worker = Worker(scheduler=scheduler, name="early")
    await worker._process(claimed)

    assert worker.counts["deferred"] == 1
    assert (await scheduler.queue.stats("default")).delayed == 1
    record = await scheduler.persistence.get_invocation(handle.id)
    assert record.status is TaskState.RUNNING
    assert (await scheduler.list_dead_letters()).total == 0


async def test_task_outliving_its_lease_runs_once(scheduler):
    """Heartbeats keep the execution record alive, not just the message."""
    starts = []

    @task(name="redelivery.long")
    async def body() -> str:
        starts.append(1)
        await asyncio.sleep(2.5)
        return "finished"

    scheduler.register(body)
    async with running_worker(scheduler, "a", lease_seconds=1.0) as worker:
        worker._heartbeat._interval = 0.2  # below the public 1s minimum
        handle = await scheduler.enqueue(body)
        assert await handle.result(timeout=8) == "finished"
        assert worker.counts["skipped_stale"] == 0
    assert len(starts) == 1
    history = await scheduler.persistence.get_execution_history(handle.id)
    assert [item.status for item in history.items] == [ExecutionStatus.SUCCEEDED]


async def test_crash_after_renewals_is_still_recovered(scheduler):
    starts = []

    @task(name="redelivery.renewed_crash")
    async def body() -> str:
        starts.append(1)
        if len(starts) == 1:
            await asyncio.Event().wait()
        return "recovered"

    scheduler.register(body)
    async with running_worker(scheduler, "a", lease_seconds=0.6) as dead:
        dead._heartbeat._interval = 0.1
        handle = await scheduler.enqueue(body)
        await asyncio.sleep(1.3)  # two leases: only renewals keep it owned
        record = await scheduler.persistence.get_invocation(handle.id)
        assert (record.status, record.worker_id) == (TaskState.RUNNING, dead.id)
        await crash(dead)
        async with running_worker(scheduler, "b", lease_seconds=1.0):
            assert await handle.result(timeout=6) == "recovered"
    assert len(starts) == 2
