"""Redis: a client dying between two commands must never lose a message.

Each test repeats an operation, cutting the connection one command later every
time, and then checks as a fresh client that the message is still delivered.
"""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import fake_redis_client, live_redis_client

from taskflow.backends import redis as redis_backend
from taskflow.backends.redis import RedisPersistence, RedisQueue
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import TaskMessage
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.dispatcher.dispatcher import Dispatcher
from taskflow.exceptions import MessageNotFoundError, QueueError
from taskflow.persistence.models import ExecutionRecord


class Crash(Exception):
    """The simulated death of the client process."""


@pytest.fixture(params=["redis", pytest.param("redis-live", marks=pytest.mark.redis)])
async def redis_client(request):
    if request.param == "redis":
        yield fake_redis_client(), "taskflow"
        return
    async with live_redis_client() as (client, prefix):
        yield client, prefix


@asynccontextmanager
async def crash_after(client, commands: int):
    """Let *commands* round trips through, then fail every later one."""
    remaining = commands
    execute, pipeline = client.execute_command, client.pipeline

    def spend() -> None:
        nonlocal remaining
        if remaining <= 0:
            raise Crash
        remaining -= 1

    async def limited_execute(*args, **kwargs):
        spend()
        return await execute(*args, **kwargs)

    def limited_pipeline(*args, **kwargs):
        pipe = pipeline(*args, **kwargs)
        run = pipe.execute

        async def limited_run(*a, **k):
            spend()
            return await run(*a, **k)

        pipe.execute = limited_run
        return pipe

    client.execute_command, client.pipeline = limited_execute, limited_pipeline
    try:
        yield
    finally:
        client.execute_command, client.pipeline = execute, pipeline


async def until_complete(client, operation, check) -> int:
    """Run *operation* with every possible crash point; returns their number."""
    for commands in range(50):
        try:
            async with crash_after(client, commands):
                await operation(commands)
        except Crash:
            await check(commands)
        else:
            await check(commands)
            return commands
    raise AssertionError("operation never completed")


def message(message_id: str, priority: int = 3) -> TaskMessage:
    return TaskMessage(
        id=message_id, invocation_id=f"inv-{message_id}", task_name="demo", queue="q",
        priority=priority, payload=b"{}", created_at=datetime.now(tz=UTC),
    )


@pytest.mark.parametrize("delay", [None, 0.05], ids=["now", "delayed"])
async def test_reject_requeue_never_loses_the_message(redis_client, delay):
    client, prefix = redis_client
    owner = RedisQueue(client=client, prefix=prefix)
    for index in range(20):
        await owner.enqueue(message(f"m{index}"))

    claimed = []
    for _ in range(10):  # more than the operation has crash points
        got = await owner.dequeue(queues=["q"], timeout=1, lease_seconds=0.3)
        claimed.append(got.message.id)

    async def operation(commands: int) -> None:
        await owner.reject(claimed[commands], queue="q", requeue=True, delay=delay)

    async def check(_commands: int) -> None:
        """Checked for all crash points at once below."""

    points = await until_complete(client, operation, check)
    await asyncio.sleep(0.4)
    fresh = RedisQueue(client=client, prefix=prefix)
    await fresh.recover_expired()
    seen = []
    while (got := await fresh.dequeue(queues=["q"], timeout=0.2)) is not None:
        seen.append(got.message.id)
        await fresh.acknowledge(got.message.id, queue="q")
    assert points >= 1
    assert sorted(seen) == sorted(f"m{index}" for index in range(20))


async def test_reject_by_a_stale_owner_leaves_the_new_owner_alone(redis_client):
    client, prefix = redis_client
    stale, current = (RedisQueue(client=client, prefix=prefix) for _ in range(2))
    await stale.enqueue(message("m"))
    assert await stale.dequeue(queues=["q"], timeout=1, lease_seconds=0.05)
    await asyncio.sleep(0.1)
    assert await current.recover_expired() == 1
    claimed = await current.dequeue(queues=["q"], timeout=1, lease_seconds=30)
    assert claimed is not None and claimed.message.delivery_count == 2

    for kwargs in ({"requeue": True}, {"requeue": True, "delay": 1.0}, {"requeue": False}):
        with pytest.raises(MessageNotFoundError):
            await stale.reject("m", queue="q", **kwargs)
        stats = await current.stats("q")
        assert (stats.in_flight, stats.ready, stats.delayed) == (1, 0, 0)

    await current.reject("m", queue="q", requeue=True)
    stats = await current.stats("q")
    assert (stats.in_flight, stats.ready, stats.delayed) == (0, 1, 0)


async def test_stale_reject_within_one_process_does_not_duplicate(redis_client):
    """The same queue object claimed the message again after losing the lease.

    ``reject`` cannot tell the two claims apart, so the first call is refused.
    """
    client, prefix = redis_client
    queue = RedisQueue(client=client, prefix=prefix)
    await queue.enqueue(message("m"))
    await queue.dequeue(queues=["q"], timeout=1, lease_seconds=0.05)
    await asyncio.sleep(0.1)
    await queue.recover_expired()
    await queue.dequeue(queues=["q"], timeout=1, lease_seconds=30)

    with pytest.raises(MessageNotFoundError):
        await queue.reject("m", queue="q", requeue=True)
    assert (await queue.stats("q")).in_flight == 1
    await queue.reject("m", queue="q", requeue=True)  # the remaining claim
    stats = await queue.stats("q")
    assert (stats.in_flight, stats.ready) == (0, 1)


async def dispatch(persistence: RedisPersistence, message_id: str) -> None:
    await persistence.save_invocation(
        TaskInvocation(
            id=f"inv-{message_id}", task_name="demo", queue="q", status=TaskState.QUEUED,
            created_at=datetime.now(tz=UTC),
        ),
        dispatch=message(message_id),
    )


@pytest.mark.parametrize("leased", [False, True], ids=["dispatcher", "leased"])
async def test_consume_outbox_never_loses_a_record(redis_client, monkeypatch, leased):
    monkeypatch.setattr(redis_backend, "_OUTBOX_LEASE_SECONDS", 0.1, raising=False)
    client, prefix = redis_client
    persistence = RedisPersistence(client=client, prefix=prefix)
    claim = {"claimed_by": "d1", "lease_seconds": 0.1} if leased else {}

    async def operation(_commands: int) -> None:
        await persistence.consume_outbox(limit=2, **claim)

    async def check(commands: int) -> None:
        # The process is gone before it relayed anything.
        await asyncio.sleep(0.15)
        again = RedisPersistence(client=client, prefix=prefix)
        records = await again.consume_outbox(limit=10, claimed_by="d2", lease_seconds=30)
        assert sorted(r.id for r in records) == ["m1", "m2", "m3"], f"crash point {commands}"
        assert await again.count_unsent_outbox() == 3
        await again.mark_outbox_sent([r.id for r in records])
        assert await again.count_unsent_outbox() == 0
        await fill()

    async def fill() -> None:
        for message_id in ("m1", "m2", "m3"):
            await dispatch(persistence, message_id)

    await fill()
    assert await until_complete(client, operation, check) >= 1


async def test_outbox_release_and_recovery_never_lose_a_record(redis_client):
    client, prefix = redis_client
    persistence = RedisPersistence(client=client, prefix=prefix)

    async def release(_commands: int) -> None:
        await persistence.record_outbox_failure(["m"], "broker down")

    async def recover(_commands: int) -> None:
        await persistence.recover_expired_outbox(now=datetime.now(tz=UTC) + timedelta(minutes=1))

    async def check(commands: int) -> None:
        assert await persistence.count_unsent_outbox() == 1, f"crash point {commands}"
        await persistence.mark_outbox_sent(["m"])
        await claim()

    async def claim() -> None:
        await dispatch(persistence, "m")
        assert await persistence.consume_outbox(limit=1, claimed_by="d", lease_seconds=30)

    await claim()
    assert await until_complete(client, release, check) >= 1
    assert await until_complete(client, recover, check) >= 1


async def test_records_left_by_a_failed_relay_are_relayed_later(redis_client, monkeypatch):
    monkeypatch.setattr(redis_backend, "_OUTBOX_LEASE_SECONDS", 0.1, raising=False)
    client, prefix = redis_client
    persistence = RedisPersistence(client=client, prefix=prefix)
    queue = RedisQueue(client=client, prefix=prefix)
    dispatcher = Dispatcher(queue=queue, persistence=persistence)
    for message_id in ("m1", "m2"):
        await dispatch(persistence, message_id)

    enqueue = dispatcher.enqueue_message

    async def failing(_message):
        raise QueueError("broker down")

    monkeypatch.setattr(dispatcher, "enqueue_message", failing)
    assert await dispatcher.drain_outbox() == 0
    monkeypatch.setattr(dispatcher, "enqueue_message", enqueue)
    await asyncio.sleep(0.15)
    assert await dispatcher.drain_outbox() == 2
    assert (await queue.stats("q")).ready == 2


async def test_orphans_of_older_versions_are_relayed(redis_client, monkeypatch):
    """Older versions moved records to the in-flight list without any claim."""
    monkeypatch.setattr(redis_backend, "_OUTBOX_LEASE_SECONDS", 0.1, raising=False)
    client, prefix = redis_client
    persistence = RedisPersistence(client=client, prefix=prefix)
    await dispatch(persistence, "m")
    raw = await client.lpop(persistence.key("outbox"))
    await client.rpush(persistence.key("outbox", "processing"), raw)
    # Its dispatcher may still be relaying it: only pick it up after a lease.
    assert await persistence.consume_outbox(limit=10) == []
    await asyncio.sleep(0.15)
    assert [r.id for r in await persistence.consume_outbox(limit=10)] == ["m"]


@pytest.mark.parametrize("status", [TaskState.CLAIMED, TaskState.RUNNING])
async def test_recovery_never_strands_an_expired_invocation(redis_client, status):
    """An execution marked lost is not looked at again, so its invocation must
    already be back in the queue at that moment."""
    client, prefix = redis_client
    persistence = RedisPersistence(client=client, prefix=prefix)
    now = datetime.now(tz=UTC)

    async def recover(_commands: int) -> None:
        await persistence.requeue_expired_claims(now=now, lease_seconds=0)

    async def expired_claim() -> None:
        await persistence.save_invocation(
            TaskInvocation(
                id="inv",
                task_name="demo",
                queue="q",
                status=status,
                worker_id="dead",
                created_at=now,
            )
        )
        await persistence.start_execution(
            ExecutionRecord(
                id="exe",
                invocation_id="inv",
                attempt=1,
                worker_id="dead",
                started_at=now,
                fence=1,
                lease_expires_at=now - timedelta(seconds=5),
            )
        )

    async def check(commands: int) -> None:
        again = RedisPersistence(client=client, prefix=prefix)
        await again.requeue_expired_claims(now=now, lease_seconds=0)
        record = await again.get_invocation("inv")
        assert record.status is TaskState.QUEUED, f"crash point {commands}"
        [execution, *_] = (await again.get_execution_history("inv")).items
        assert execution.status is ExecutionStatus.LOST
        for state in TaskState:  # the status index moved along
            ids = await client.smembers(f"{prefix}:idx:inv:status:{state.value}")
            assert ids == ({"inv"} if state is TaskState.QUEUED else set())
        await expired_claim()

    await expired_claim()
    assert await until_complete(client, recover, check) >= 1
    # As on the other backends, a requeued invocation has no worker.
    await recover(0)
    assert (await persistence.get_invocation("inv")).worker_id is None
