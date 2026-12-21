"""Regression tests pinning the semantics the memory queue fast paths rely on.

The memory queue was optimized (uncontended enqueue skips the state lock,
``notify_all`` is only issued when a consumer is actually waiting, claiming
skips empty queues).  These tests lock in the observable behaviour that must
not change: priority FIFO order, delayed delivery, leases, capacity, pause,
requeue and waiter wake-ups.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from taskflow._utils import utcnow
from taskflow.backends.memory import MemoryQueue
from taskflow.core.messages import TaskMessage
from taskflow.exceptions import MessageNotFoundError, QueueFullError


def make_message(
    message_id: str,
    queue: str = "q",
    *,
    priority: int = 0,
    delay: float | None = None,
) -> TaskMessage:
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
async def queue():
    q = MemoryQueue()
    await q.connect()
    yield q
    await q.close()


async def drain(queue: MemoryQueue, expected: list[str], queue_name: str = "q") -> list[str]:
    seen = []
    for _ in expected:
        claimed = await queue.dequeue(queues=[queue_name], timeout=1.0)
        assert claimed is not None
        seen.append(claimed.message.id)
        await queue.acknowledge(claimed.message.id, queue=queue_name)
    return seen


async def test_priority_then_fifo_order(queue):
    await queue.enqueue(make_message("low-1", priority=1))
    await queue.enqueue(make_message("high-1", priority=9))
    await queue.enqueue(make_message("mid-1", priority=5))
    await queue.enqueue(make_message("high-2", priority=9))
    await queue.enqueue(make_message("low-2", priority=1))
    assert await drain(queue, ["a"] * 5) == ["high-1", "high-2", "mid-1", "low-1", "low-2"]


async def test_delayed_message_is_not_claimable_until_ready(queue):
    await queue.enqueue(make_message("later", delay=0.1))
    assert await queue.dequeue(queues=["q"], timeout=0.01) is None
    stats = await queue.stats("q")
    assert stats.delayed == 1 and stats.ready == 0
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None and claimed.message.id == "later"
    assert claimed.message.ready_at is None


async def test_past_ready_at_is_delivered_immediately_and_cleared(queue):
    message = make_message("past")
    message.ready_at = utcnow() - timedelta(seconds=5)
    await queue.enqueue(message)
    assert (await queue.stats("q")).ready == 1
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None and claimed.message.id == "past"
    assert claimed.message.ready_at is None


async def test_capacity_limit_rejects_and_recovers():
    queue = MemoryQueue(capacities={"q": 1})
    await queue.connect()
    await queue.enqueue(make_message("m1"))
    with pytest.raises(QueueFullError):
        await queue.enqueue(make_message("m2"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None
    # Ack frees capacity again.
    await queue.acknowledge("m1", queue="q")
    await queue.enqueue(make_message("m2"))
    assert (await queue.stats("q")).ready == 1
    await queue.close()


async def test_paused_queue_holds_messages_until_resume(queue):
    await queue.pause("q")
    await queue.enqueue(make_message("m1"))
    assert await queue.dequeue(queues=["q"], timeout=0.01) is None
    await queue.resume("q")
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None and claimed.message.id == "m1"


async def test_acknowledge_removes_in_flight_and_double_ack_raises(queue):
    await queue.enqueue(make_message("m1"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None
    assert (await queue.stats("q")).in_flight == 1
    await queue.acknowledge("m1", queue="q")
    assert (await queue.stats("q")).in_flight == 0
    with pytest.raises(MessageNotFoundError):
        await queue.acknowledge("m1", queue="q")


async def test_renew_lease_extends_expiry_and_is_visible_on_claimed_lease(queue):
    await queue.enqueue(make_message("m1"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.05)
    assert claimed is not None
    expiry = await queue.renew_lease(claimed, lease_seconds=5.0)
    # The claimed lease object is the stored lease: renewing updates it.
    assert claimed.lease.expires_at == expiry
    await asyncio.sleep(0.1)  # old lease would have lapsed by now
    assert await queue.recover_expired() == 0


async def test_expired_lease_is_recovered_and_redelivered(queue):
    await queue.enqueue(make_message("m1"))
    first = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.05)
    assert first is not None
    await asyncio.sleep(0.1)
    assert await queue.recover_expired() == 1
    second = await queue.dequeue(queues=["q"], timeout=1.0)
    assert second is not None and second.message.id == "m1"
    assert second.message.delivery_count == 2


async def test_reject_requeue_immediate_and_delayed(queue):
    await queue.enqueue(make_message("m1"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None
    await queue.reject("m1", queue="q", requeue=True)
    reclaimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert reclaimed is not None and reclaimed.message.id == "m1"

    # A generous delay keeps this deterministic: under CPU contention the
    # 10 ms wait can overshoot by tens of milliseconds, so a 50 ms delay
    # could legitimately become ready mid-wait on a loaded machine.
    await queue.reject("m1", queue="q", requeue=True, delay=1.0)
    assert await queue.dequeue(queues=["q"], timeout=0.01) is None
    delivered = await queue.dequeue(queues=["q"], timeout=3.0)
    assert delivered is not None and delivered.message.id == "m1"


async def test_reject_without_requeue_discards(queue):
    await queue.enqueue(make_message("m1"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None
    await queue.reject("m1", queue="q")
    assert await queue.dequeue(queues=["q"], timeout=0.01) is None


async def test_dequeue_waiter_is_woken_by_enqueue(queue):
    waiter = asyncio.create_task(queue.dequeue(queues=["q"], timeout=5.0))
    await asyncio.sleep(0)  # let the waiter reach cond.wait()
    await asyncio.sleep(0)
    start = asyncio.get_running_loop().time()
    await queue.enqueue(make_message("m1"))
    claimed = await waiter
    elapsed = asyncio.get_running_loop().time() - start
    assert claimed is not None and claimed.message.id == "m1"
    assert elapsed < 1.0  # woke up promptly instead of polling to the timeout
    assert queue._waiters == 0


async def test_multiple_waiters_are_all_woken(queue):
    waiters = [
        asyncio.create_task(queue.dequeue(queues=["q"], timeout=5.0)) for _ in range(3)
    ]
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    for i in range(3):
        await queue.enqueue(make_message(f"m{i}"))
    claimed = await asyncio.gather(*waiters)
    assert {c.message.id for c in claimed if c is not None} == {"m0", "m1", "m2"}
    assert queue._waiters == 0


async def test_cancelled_dequeue_clears_waiter_count(queue):
    waiter = asyncio.create_task(queue.dequeue(queues=["q"], timeout=None))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert queue._waiters == 1
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert queue._waiters == 0


async def test_purge_clears_all_message_stores(queue):
    await queue.enqueue(make_message("ready"))
    await queue.enqueue(make_message("delayed", delay=60))
    await queue.enqueue(make_message("flight"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None
    purged = await queue.purge("q")
    assert purged == 3
    stats = await queue.stats("q")
    assert stats.ready == 0 and stats.delayed == 0 and stats.in_flight == 0


async def test_stats_and_depths_report_queue_state(queue):
    await queue.enqueue(make_message("m1"))
    await queue.enqueue(make_message("m2", delay=60))
    stats = await queue.stats("q")
    assert (stats.ready, stats.delayed, stats.in_flight, stats.paused) == (1, 1, 0, False)
    assert await queue.depths(["q", "other"]) == {"q": 2, "other": 0}


async def test_enqueue_sets_created_at_when_missing(queue):
    message = make_message("m1")
    message.created_at = None
    await queue.enqueue(message)
    assert message.created_at is not None
