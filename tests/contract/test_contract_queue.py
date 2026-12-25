"""Contract test suite for QueueBackend implementations.

Every queue backend must pass these tests; third-party backends can reuse the
suite directly (see docs/development/custom_backend.md).

Hermetic backends (memory, SQLite, fakeredis) always run. The ``postgres`` and
``redis-live`` variants run when ``TASKFLOW_TEST_POSTGRES_URL`` /
``TASKFLOW_TEST_REDIS_URL`` are set and skip otherwise (see
``tests/contract/services.py``).
"""

import asyncio
from datetime import timedelta

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)

from taskflow.core.messages import TaskMessage

QUEUE_BACKENDS = [
    "memory",
    "sqlite",
    "redis",
    pytest.param("redis-live", marks=pytest.mark.redis),
    pytest.param("postgres", marks=pytest.mark.postgres),
]


def make_message(message_id: str, queue: str = "q", priority: int = 0, delay: float | None = None) -> TaskMessage:
    from taskflow._utils import utcnow

    return TaskMessage(
        id=message_id,
        invocation_id=f"inv-{message_id}",
        task_name="demo",
        queue=queue,
        priority=priority,
        payload=message_id.encode(),
        ready_at=utcnow() + timedelta(seconds=delay) if delay else None,
        created_at=utcnow(),
    )


@pytest.fixture
async def queue(request):
    param = request.param
    if param == "redis-live":
        from taskflow.backends.redis import RedisQueue

        async with live_redis_client() as (client, prefix):
            q = RedisQueue(client=client, prefix=prefix)
            await q.connect()
            yield q
            await q.close()
        return
    if param == "memory":
        from taskflow.backends.memory import MemoryQueue

        q = MemoryQueue()
    elif param == "sqlite":
        from taskflow.backends.sqlite import SQLiteQueue

        q = SQLiteQueue(":memory:")
    elif param == "redis":
        from taskflow.backends.redis import RedisQueue

        q = RedisQueue(client=fake_redis_client())
    elif param == "postgres":
        from taskflow.backends.postgres import PostgresQueue

        dsn = require_postgres()
        await reset_postgres(dsn)
        q = PostgresQueue(dsn)
    else:
        raise ValueError(f"unknown queue backend {param}")
    await q.connect()
    yield q
    await q.close()


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_fifo_within_same_priority(queue):
    for i in range(5):
        await queue.enqueue(make_message(f"m{i}"))
    seen = []
    for _ in range(5):
        claimed = await queue.dequeue(queues=["q"], timeout=1.0)
        assert claimed is not None
        seen.append(claimed.message.id)
        await queue.acknowledge(claimed.message.id, queue="q")
    assert seen == ["m0", "m1", "m2", "m3", "m4"]


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_priority_ordering(queue):
    await queue.enqueue(make_message("low", priority=1))
    await queue.enqueue(make_message("high", priority=9))
    await queue.enqueue(make_message("mid", priority=5))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed.message.id == "high"
    await queue.acknowledge("high", queue="q")
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed.message.id == "mid"
    await queue.acknowledge("mid", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_delayed_delivery(queue):
    await queue.enqueue(make_message("later", delay=0.3))
    early = await queue.dequeue(queues=["q"], timeout=0.1)
    assert early is None
    await asyncio.sleep(0.35)
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None and claimed.message.id == "later"


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_lease_expiry_recovers_for_redelivery(queue):
    await queue.enqueue(make_message("leased-2"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.2)
    assert claimed is not None
    await asyncio.sleep(0.3)  # let the lease lapse without acking (simulated crash)
    recovered = await queue.recover_expired()
    assert recovered >= 1
    redelivered = await queue.dequeue(queues=["q"], timeout=1.0)
    assert redelivered is not None and redelivered.message.id == "leased-2"
    assert redelivered.message.delivery_count >= 1
    await queue.acknowledge("leased-2", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_lease_renewal_extends_visibility(queue):
    await queue.enqueue(make_message("renew"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.4)
    assert claimed is not None
    await queue.renew_lease(claimed, lease_seconds=5.0)
    await asyncio.sleep(0.5)
    recovered = await queue.recover_expired()
    assert recovered == 0  # renewed lease must NOT be recovered
    # cleanup
    await queue.acknowledge("renew", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_reject_requeues(queue):
    await queue.enqueue(make_message("rejected"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    await queue.reject(claimed.message.id, queue="q", requeue=True)
    again = await queue.dequeue(queues=["q"], timeout=1.0)
    assert again is not None and again.message.id == "rejected"
    await queue.reject(again.message.id, queue="q", requeue=False)
    assert await queue.dequeue(queues=["q"], timeout=0.1) is None


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_unknown_message_ack_raises(queue):
    from taskflow.exceptions import MessageNotFoundError

    with pytest.raises(MessageNotFoundError):
        await queue.acknowledge("does-not-exist", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_pause_skips_and_resume_restores(queue):
    await queue.enqueue(make_message("paused-msg"))
    await queue.pause("q")
    assert await queue.dequeue(queues=["q"], timeout=0.15) is None
    await queue.resume("q")
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_purge_drops_everything(queue):
    await queue.enqueue(make_message("p1"))
    await queue.enqueue(make_message("p2", delay=5))
    count = await queue.purge("q")
    assert count >= 2
    assert await queue.dequeue(queues=["q"], timeout=0.1) is None


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_stats_and_depths(queue):
    await queue.enqueue(make_message("s1"))
    await queue.enqueue(make_message("s2", delay=5))
    stats = await queue.stats("q")
    assert stats.ready + stats.delayed + stats.in_flight == 2
    depths = await queue.depths(["q"])
    assert depths["q"] == 2


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_concurrent_claim_no_duplicates(queue):
    """Two concurrent consumers must claim different messages."""
    for i in range(6):
        await queue.enqueue(make_message(f"c{i}"))
    claimed_ids: list[str] = []

    async def consumer():
        while True:
            claimed = await queue.dequeue(queues=["q"], timeout=0.15)
            if claimed is None:
                return
            claimed_ids.append(claimed.message.id)
            await queue.acknowledge(claimed.message.id, queue="q")

    await asyncio.gather(consumer(), consumer())
    assert len(claimed_ids) == 6
    assert len(set(claimed_ids)) == 6


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_reject_with_delay_redelivers_only_after_the_delay(queue):
    await queue.enqueue(make_message("deferred"))
    claimed = await queue.dequeue(queues=["q"], timeout=2.0, lease_seconds=30)
    assert claimed is not None
    await queue.reject(claimed.message.id, queue="q", requeue=True, delay=0.5)

    assert await queue.dequeue(queues=["q"], timeout=0.1, lease_seconds=30) is None
    again = await queue.dequeue(queues=["q"], timeout=3.0, lease_seconds=30)
    assert again is not None
    assert again.message.id == claimed.message.id
    await queue.acknowledge(again.message.id, queue="q")
