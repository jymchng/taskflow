"""Several schedulers on one store: one relay per message, one owner per claim."""

from __future__ import annotations

import asyncio

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, middleware, task
from taskflow._utils import new_id, utcnow
from taskflow.backends.memory import MemoryPersistence, MemoryQueue
from taskflow.backends.sqlite import SQLitePersistence, SQLiteQueue
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import TaskMessage
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.dispatcher import dispatcher as dispatcher_module
from taskflow.dispatcher.dispatcher import Dispatcher
from taskflow.exceptions import QueueError
from taskflow.worker.worker import Worker


@pytest.fixture(params=["memory", "sqlite"])
async def persistence(request, tmp_path):
    if request.param == "memory":
        backend = MemoryPersistence()
    else:
        backend = SQLitePersistence(tmp_path / "relay.sqlite3")
    await backend.connect()
    yield backend
    await backend.close()


class RecordingQueue:
    """Records relayed messages; can hold or fail a chosen enqueue."""

    def __init__(self, *, hold_at: int | None = None, fail_at: int | None = None) -> None:
        self.relayed: list[str] = []
        self.holding, self.release = asyncio.Event(), asyncio.Event()
        self._hold_at, self._fail_at = hold_at, fail_at

    async def enqueue(self, message: TaskMessage) -> None:
        if len(self.relayed) == self._fail_at:
            raise QueueError("queue down")
        if len(self.relayed) == self._hold_at:
            self.holding.set()
            await self.release.wait()
        self.relayed.append(message.id)


async def save_messages(persistence, count: int) -> list[str]:
    ids = [f"msg-{n}" for n in range(count)]
    for n, message_id in enumerate(ids):
        invocation = TaskInvocation(
            id=f"inv-{n}", task_name="t", queue="default", status=TaskState.QUEUED
        )
        await persistence.save_invocation(
            invocation,
            dispatch=TaskMessage(
                id=message_id, invocation_id=invocation.id, task_name="t", queue="default"
            ),
        )
    return ids


async def test_two_schedulers_relay_each_message_once(persistence):
    ids = await save_messages(persistence, 5)
    first, second = RecordingQueue(hold_at=2), RecordingQueue()
    relaying = asyncio.create_task(Dispatcher(first, persistence).drain_outbox())
    await first.holding.wait()

    assert await Dispatcher(second, persistence).drain_outbox() == 0

    first.release.set()
    assert await relaying == 5
    assert (first.relayed, second.relayed) == (ids, [])
    assert await persistence.count_unsent_outbox() == 0


async def test_messages_of_a_dead_relay_are_relayed_after_its_lease(persistence):
    ids = await save_messages(persistence, 2)
    queue = RecordingQueue()
    dispatcher = Dispatcher(queue, persistence)

    # The first is still leased, the second lease has run out.
    assert await persistence.consume_outbox(limit=1, claimed_by="dead", lease_seconds=3600)
    assert await persistence.consume_outbox(limit=1, claimed_by="dead", lease_seconds=0)
    assert await dispatcher.drain_outbox() == 1
    assert queue.relayed == ids[1:]


async def test_failed_relay_releases_the_rest_in_order(persistence):
    ids = await save_messages(persistence, 4)
    failing, healthy = RecordingQueue(fail_at=1), RecordingQueue()

    assert await Dispatcher(failing, persistence, enqueue_retries=1).drain_outbox() == 1
    # No lease to wait for, although another scheduler takes over.
    assert await Dispatcher(healthy, persistence).drain_outbox() == 3
    assert failing.relayed + healthy.relayed == ids


async def test_relay_stops_before_its_lease_can_expire(persistence, monkeypatch):
    ids = await save_messages(persistence, 3)
    queue = RecordingQueue()
    dispatcher = Dispatcher(queue, persistence)
    lease = dispatcher_module._OUTBOX_LEASE_SECONDS
    now = 0.0
    monkeypatch.setattr(dispatcher_module.time, "monotonic", lambda: now)
    enqueue = queue.enqueue

    async def slow_enqueue(message):
        nonlocal now
        await enqueue(message)
        now += lease * 0.6

    monkeypatch.setattr(queue, "enqueue", slow_enqueue)
    assert await dispatcher.drain_outbox() == 1
    assert await dispatcher.drain_outbox() == 1
    assert await dispatcher.drain_outbox() == 1
    assert queue.relayed == ids


@pytest.fixture(params=["memory", "sqlite"])
async def scheduler(request, tmp_path):
    backends = {}
    if request.param == "sqlite":
        path = tmp_path / "claims.sqlite3"
        backends = {"queue": SQLiteQueue(path), "persistence": SQLitePersistence(path)}
    else:
        backends = {"queue": MemoryQueue(), "persistence": MemoryPersistence()}
    instance = Scheduler(config=fast_config(builtin_worker=False), **backends)
    await instance.start()
    yield instance
    await instance.stop(grace=0)


@pytest.mark.parametrize("path", ["claim", "queue_wait_expired", "unknown_task"])
async def test_duplicate_does_not_take_a_live_claim(scheduler, path):
    """The owner is CLAIMED, waiting to start, when a duplicate is delivered."""
    ran = []
    waiting, start = asyncio.Event(), asyncio.Event()

    @task(name="claims.live", queue_wait_timeout=3600.0)
    async def body() -> None:
        ran.append(1)

    @middleware()
    class HoldBeforeStart:
        async def before_execution(self, context, definition):
            if not waiting.is_set():  # only the owner
                waiting.set()
                await start.wait()

    scheduler.register(body)
    scheduler.middlewares.add_global(HoldBeforeStart())
    handle = await scheduler.enqueue(body)

    async def next_message():
        return await scheduler.queue.dequeue(queues=["default"], timeout=30, lease_seconds=3600)

    owner, other = (Worker(scheduler=scheduler, name=name) for name in ("owner", "other"))
    owning = asyncio.create_task(owner._process(await next_message()))
    await waiting.wait()

    await scheduler.queue.enqueue(
        TaskMessage(
            id=new_id("msg"),
            invocation_id=handle.id,
            task_name="claims.live",
            queue="default",
            payload=b"{}",
            created_at=utcnow(),
        )
    )
    duplicate = await next_message()
    if path == "queue_wait_expired":
        other._queue_wait_expired = lambda *_: (True, 1.0)
    elif path == "unknown_task":
        duplicate.message.task_name = "claims.missing"
    await other._process(duplicate)

    assert other.counts["deferred"] == 1
    record = await scheduler.persistence.get_invocation(handle.id)
    assert (record.status, record.worker_id) == (TaskState.CLAIMED, owner.id)
    start.set()
    await owning
    assert ran == [1]
    assert owner.counts["succeeded"] == 1
    history = await scheduler.persistence.get_execution_history(handle.id)
    assert [item.status for item in history.items] == [ExecutionStatus.SUCCEEDED]
