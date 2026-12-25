"""Custom backend example: a minimal FIFO in-process queue.

Shows the minimum `QueueBackend` a third-party transport must implement and
how it composes with taskflow's scheduler. For a real backend, copy
`tests/contract/test_contract_queue.py` and make it pass.
"""

from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timedelta
from typing import Any

from taskflow import Scheduler, task
from taskflow.backends.base import FenceToken
from taskflow.core.messages import ClaimedMessage, LeaseInfo, QueueStats, TaskMessage
from taskflow.queue.capabilities import QueueCapabilities
from taskflow._utils import new_token, utcnow


class MinimalFifoQueue:
    """FIFO-only transport: no priorities, no delays — honest capabilities."""

    def __init__(self) -> None:
        self._queues: dict[str, deque[TaskMessage]] = {}
        self._in_flight: dict[str, TaskMessage] = {}
        self._lock = asyncio.Lock()
        self._event = asyncio.Event()

    async def connect(self) -> None: ...
    async def close(self) -> None: ...
    async def now(self) -> datetime:
        return utcnow()

    def capabilities(self) -> QueueCapabilities:
        return QueueCapabilities(
            acknowledgement=True, at_least_once=True, fifo=True,
        )

    async def health(self) -> dict[str, Any]:
        return {"healthy": True, "backend": "minimal-fifo"}

    async def enqueue(self, message: TaskMessage) -> None:
        if message.ready_at is not None and message.ready_at > utcnow():
            raise NotImplementedError("minimal backend: no delayed delivery")
        async with self._lock:
            self._queues.setdefault(message.queue, deque()).append(message)
        self._event.set()

    async def dequeue(self, *, queues, timeout=None, lease_seconds=300.0):
        deadline = asyncio.get_running_loop().time() + timeout if timeout else None
        while True:
            async with self._lock:
                for name in queues:
                    q = self._queues.get(name)
                    if q:
                        message = q.popleft()
                        self._in_flight[message.id] = message
                        lease = LeaseInfo(
                            token=new_token(),
                            expires_at=utcnow() + timedelta(seconds=lease_seconds),
                            fence=1,
                        )
                        return ClaimedMessage(message=message, lease=lease)
            if deadline is None or asyncio.get_running_loop().time() > deadline:
                return None
            self._event.clear()
            try:
                await asyncio.wait_for(self._event.wait(), timeout=0.1)
            except TimeoutError:
                pass  # nothing arrived; look again until the deadline

    async def renew_lease(self, claimed: ClaimedMessage, *, lease_seconds: float) -> datetime:
        return utcnow() + timedelta(seconds=lease_seconds)

    async def acknowledge(self, message_id: str, *, queue: str) -> None:
        async with self._lock:
            self._in_flight.pop(message_id, None)

    async def reject(self, message_id: str, *, queue: str, requeue: bool = False, delay=None) -> None:
        await self.acknowledge(message_id, queue=queue)

    async def recover_expired(self) -> int:
        return 0  # leases are not enforced in the minimal backend

    async def purge(self, queue: str) -> int:
        async with self._lock:
            q = self._queues.get(queue, deque())
            self._queues[queue] = deque()
            return len(q)

    async def pause(self, queue: str) -> None: ...
    async def resume(self, queue: str) -> None: ...

    async def stats(self, queue: str) -> QueueStats:
        async with self._lock:
            return QueueStats(name=queue, ready=len(self._queues.get(queue, ())))

    async def depths(self, queues) -> dict[str, int]:
        async with self._lock:
            return {name: len(self._queues.get(name, ())) for name in queues}


@task()
async def demo() -> str:
    return "ran on a custom queue"


async def main() -> None:
    scheduler = Scheduler(
        config={"engine_enabled": False, "payload_max_bytes": 100_000},
        queue=MinimalFifoQueue(),
    )
    scheduler.register(demo)
    await scheduler.start()
    handle = await scheduler.enqueue(demo)
    print("custom-queue result:", await handle.result(timeout=10))
    await scheduler.stop()

    _ = FenceToken  # fences come from CoordinationBackend when you add one


if __name__ == "__main__":
    asyncio.run(main())
