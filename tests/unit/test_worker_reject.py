"""How the worker hands messages back to queues with and without claim checks."""

from __future__ import annotations

import asyncio

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler
from taskflow._utils import utcnow
from taskflow.backends.memory import MemoryQueue
from taskflow.core.messages import TaskMessage
from taskflow.queue.capabilities import QueueCapabilities
from taskflow.worker.worker import Worker


class ThirdPartyQueue(MemoryQueue):
    """Written for an earlier version: no ``claim`` parameter, no capability."""

    def capabilities(self) -> QueueCapabilities:
        return QueueCapabilities(acknowledgement=True, nack_requeue=True)

    async def reject(self, message_id, *, queue, requeue=False, delay=None) -> None:
        await super().reject(message_id, queue=queue, requeue=requeue, delay=delay)


async def claim(queue: MemoryQueue, lease_seconds: float):
    claimed = await queue.dequeue(queues=["default"], timeout=1, lease_seconds=lease_seconds)
    assert claimed is not None
    return claimed


@pytest.fixture
def setup(request):
    scheduler = Scheduler(config=fast_config(builtin_worker=False), queue=request.param())
    return scheduler, Worker(scheduler=scheduler, queues=("default",))


async def enqueue(scheduler: Scheduler) -> None:
    await scheduler.queue.enqueue(
        TaskMessage(
            id="m", invocation_id="i", task_name="t", queue="default", created_at=utcnow()
        )
    )


@pytest.mark.parametrize("setup", [MemoryQueue], indirect=True)
async def test_worker_with_a_lost_lease_does_not_requeue_the_new_owners_message(setup):
    scheduler, worker = setup
    await enqueue(scheduler)
    stale = await claim(scheduler.queue, 0.01)
    await asyncio.sleep(0.05)
    await scheduler.queue.recover_expired()
    await claim(scheduler.queue, 60)
    await worker._return_message(stale)
    stats = await scheduler.queue.stats("default")
    assert (stats.in_flight, stats.ready) == (1, 0)


@pytest.mark.parametrize("setup", [MemoryQueue, ThirdPartyQueue], indirect=True)
async def test_worker_requeues_its_own_message(setup):
    scheduler, worker = setup
    await enqueue(scheduler)
    await worker._return_message(await claim(scheduler.queue, 60))
    stats = await scheduler.queue.stats("default")
    assert (stats.in_flight, stats.ready) == (0, 1)
