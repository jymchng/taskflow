"""Limits tests with the in-memory coordination backend."""

import asyncio
from datetime import UTC, datetime, timedelta

from taskflow.backends.memory import MemoryCoordination
from taskflow.core.task import RateLimitSpec, TaskDefinition
from taskflow.exceptions import RateLimitExceededError
from taskflow.limits.concurrency import LimitsEnforcer


def _definition(max_concurrency=None, rate_limit=None):
    async def fn():
        return 1

    return TaskDefinitionShim(fn, max_concurrency, rate_limit)


class TaskDefinitionShim:
    def __init__(self, fn, max_concurrency, rate_limit):

        self._definition = TaskDefinition(func=fn, name="limited", max_concurrency=max_concurrency, rate_limit=rate_limit)

    def __getattr__(self, item):
        return getattr(self._definition, item)


async def test_local_task_slot_concurrency():
    limiter = LimitsEnforcer()
    definition = _definition(max_concurrency=2)
    await limiter.acquire_task_slot(definition, "e1")
    await limiter.acquire_task_slot(definition, "e2")
    # third slot must wait; run in a task and confirm it does not complete
    third = asyncio.create_task(limiter.acquire_task_slot(definition, "e3"))
    await asyncio.sleep(0.05)
    assert not third.done()
    await limiter.release_task_slot(definition, "e1")
    await asyncio.wait_for(third, timeout=2)
    await limiter.release_task_slot(definition, "e2")
    await limiter.release_task_slot(definition, "e3")


async def test_slots_work_on_a_backend_without_the_newer_lease_set_calls():
    class Older:
        def __init__(self):
            self._backend = MemoryCoordination()

        def __getattr__(self, name):
            if name in ("lease_set_try_add", "lease_set_renew"):
                raise AttributeError(name)
            return getattr(self._backend, name)

    limits = LimitsEnforcer(
        coordination=Older(), distributed=True, global_limit=2, poll_interval=0.01
    )
    running = peak = 0

    async def attempt(execution_id):
        nonlocal running, peak
        await limits.acquire_global_slot(execution_id)
        running += 1
        peak = max(peak, running)
        await limits.renew_slots()
        await asyncio.sleep(0.01)
        running -= 1
        await limits.release_global_slot(execution_id)

    await asyncio.wait_for(asyncio.gather(*(attempt(f"e{i}") for i in range(6))), timeout=30)
    assert 1 <= peak <= 2


async def test_fixed_window_rate_limit():
    # Windows start at multiples of 60 s: a real clock can enter the next one.
    class _FixedClock(MemoryCoordination):
        async def now(self):
            return datetime(2026, 1, 1, 12, 0, 59, 999999, tzinfo=UTC)

    coordination = _FixedClock()
    limit = LimitsEnforcer(coordination=coordination, rate_wait_timeout=0.15)
    spec = RateLimitSpec(limit=3, window=60.0, algorithm="fixed_window")
    definition = _definition(rate_limit=spec)
    allowed = 0
    for _ in range(5):
        try:
            await limit.acquire_rate_token(definition)
            allowed += 1
        except RateLimitExceededError:
            pass
    assert allowed == 3


async def test_rate_limit_allows_after_window_passes():
    coordination = MemoryCoordination()
    limit = LimitsEnforcer(coordination=coordination, rate_wait_timeout=5.0)
    spec = RateLimitSpec(limit=1, window=0.3, algorithm="fixed_window")
    definition = _definition(rate_limit=spec)
    await limit.acquire_rate_token(definition)
    await asyncio.sleep(0.4)  # window expires
    await limit.acquire_rate_token(definition)  # must succeed quickly


async def test_token_bucket_refills():
    coordination = MemoryCoordination()
    now = await coordination.now()
    capacity, rate = 2, 20.0
    first = await coordination.token_bucket_take("k", capacity=capacity, refill_rate=rate, now=now, cost=2)
    assert first == (True, 0.0)
    second = await coordination.token_bucket_take("k", capacity=capacity, refill_rate=rate, now=now, cost=2)
    assert second[0] is False
    later = now + timedelta(seconds=0.2)  # refills 4 tokens
    third = await coordination.token_bucket_take("k", capacity=capacity, refill_rate=rate, now=later, cost=2)
    assert third == (True, 0.0)


async def test_lease_set_sliding_window():
    coordination = MemoryCoordination()
    now = await coordination.now()
    assert await coordination.lease_set_add("k", "m1", ttl=10, now=now)
    assert await coordination.lease_set_add("k", "m2", ttl=10, now=now)
    assert not await coordination.lease_set_add("k", "m2", ttl=10, now=now)  # duplicate
    assert await coordination.lease_set_count("k", now=now) == 2
    later = now + timedelta(seconds=11)
    assert await coordination.lease_set_count("k", now=later) == 0  # expired prune


async def test_sliding_window_counter():
    coordination = MemoryCoordination()
    now = await coordination.now()
    await coordination.record_and_count("k", window=1.0, now=now)
    count2 = await coordination.record_and_count("k", window=1.0, now=now + timedelta(milliseconds=100))
    assert count2 == 2
    later = now + timedelta(seconds=2)
    count3 = await coordination.record_and_count("k", window=1.0, now=later)
    assert count3 == 1


async def test_waiting_does_not_use_up_a_sliding_window():
    """Polls of a waiting task must not keep the window full (#388)."""

    class Clock(MemoryCoordination):
        """Every look at the clock moves it on by 0.1 seconds."""

        time = datetime(2026, 1, 1, tzinfo=UTC)

        async def now(self):
            self.time += timedelta(seconds=0.1)
            return self.time

    coordination = Clock()
    limits = LimitsEnforcer(coordination=coordination, rate_wait_timeout=5.0, poll_interval=0)
    definition = _definition(rate_limit=RateLimitSpec(limit=2, window=1.0, algorithm="sliding_window"))
    admitted = []
    for _ in range(6):
        await limits.acquire_rate_token(definition)
        admitted.append(coordination.time)
    for first, third in zip(admitted, admitted[2:], strict=False):
        assert timedelta(seconds=1) <= third - first <= timedelta(seconds=1.2)
