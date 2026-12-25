"""A running task keeps its distributed concurrency slots (#388)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, Worker
from taskflow.backends.memory import (
    MemoryCoordination,
    MemoryPersistence,
    MemoryQueue,
    MemoryResultStore,
)
from taskflow.limits.concurrency import LimitsEnforcer


class Distributed(MemoryCoordination):
    """In-process, but declared as shared, with a clock that the test moves."""

    def __init__(self) -> None:
        super().__init__()
        self.offset = timedelta()
        self.asked = 0

    def capabilities(self) -> dict[str, bool]:
        return {"distributed": True}

    async def now(self) -> datetime:
        return await super().now() + self.offset

    async def lease_set_try_add(
        self, key: str, member: str, *, limit: int, ttl: float, now: datetime
    ) -> bool:
        self.asked += 1
        return await super().lease_set_try_add(key, member, limit=limit, ttl=ttl, now=now)


@pytest.mark.parametrize("limit", ["task", "queue", "global"])
async def test_a_task_longer_than_the_slot_lease_keeps_its_slot(limit: str) -> None:
    coordination = Distributed()
    shared = {
        "queue": MemoryQueue(),
        "persistence": MemoryPersistence(),
        "results": MemoryResultStore(),
        "coordination": coordination,
    }
    limits = {"queue": {"queue_limits": {"default": 1}}, "global": {"global_concurrency": 1}}
    config = fast_config(builtin_worker=False, engine_enabled=False, **limits.get(limit, {}))
    key = {"task": "task:long", "queue": "queue:default", "global": "global"}[limit]
    running = peak = 0
    first, finish = asyncio.Event(), asyncio.Event()

    async def long() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        first.set()
        await finish.wait()
        running -= 1

    # Two of them, because one worker also guards the task limit locally.
    schedulers = [Scheduler(config=config, **shared) for _ in range(2)]
    workers = []
    try:
        for scheduler in schedulers:
            scheduler.task(name="long", max_concurrency=1 if limit == "task" else None)(long)
            await scheduler.start()
            workers.append(Worker(scheduler=scheduler, concurrency=2, poll_timeout=0.02))
            await workers[-1].start()
        handles = [await schedulers[0].enqueue("long") for _ in range(4)]
        await first.wait()
        while sum(worker.active_count for worker in workers) < 4:
            await asyncio.sleep(0.01)
        # 20 minutes pass in steps of 4, with a heartbeat after each of them.
        for _ in range(5):
            coordination.offset += timedelta(minutes=4)
            for worker in workers:
                await worker._heartbeat.beat()
            asked = coordination.asked
            while coordination.asked < asked + 6:  # the waiting tasks try again
                await asyncio.sleep(0.01)
        assert peak == 1
        finish.set()
        for handle in handles:
            await handle.wait(timeout=30)
        now = await coordination.now()
        assert await coordination.lease_set_count(f"taskflow:conc:{key}", now=now) == 0
    finally:
        finish.set()
        for worker in workers:
            await worker.stop(grace=1)
        for scheduler in schedulers:
            await scheduler.stop(grace=1)


async def test_all_slots_are_renewed_in_one_call_and_released_ones_stay_free() -> None:
    coordination = Distributed()
    limits = LimitsEnforcer(
        coordination=coordination, distributed=True, queue_limits={"q": 5}, global_limit=5
    )
    limits.keep_slots_for(3600)
    calls = []
    renew = coordination.lease_set_renew

    async def observed(leases: list[tuple[str, str]], *, ttl: float, now: datetime) -> None:
        calls.append((len(leases), ttl))
        await renew(leases, ttl=ttl, now=now)

    coordination.lease_set_renew = observed  # type: ignore[method-assign]
    for execution_id in ("a", "b"):
        await limits.acquire_queue_slot("q", execution_id)
        await limits.acquire_global_slot(execution_id)
    await limits.renew_slots()
    for execution_id in ("a", "b"):
        await limits.release_queue_slot("q", execution_id)
        await limits.release_global_slot(execution_id)
    await limits.renew_slots()  # nothing is held, so nothing is asked
    assert calls == [(4, 3600)]
    now = await coordination.now()
    assert await coordination.lease_set_count("taskflow:conc:global", now=now) == 0
