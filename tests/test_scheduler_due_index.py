"""Due-schedule min-heap index (SCH-011, TF-NEXT-1).

The heap is an optimization in front of the authoritative due-scan claim:

* an idle tick (earliest fire in the future) must not touch the store;
* a due tick must still dispatch;
* two engines sharing one store must never double-dispatch, because the
  atomic claim - not the heap - remains the correctness layer.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow.clock import FakeClock
from taskflow.persistence.protocols import InvocationFilter


@task()
async def noop() -> int:
    return 1


def _scheduler(clock: FakeClock, **overrides: object) -> Scheduler:
    scheduler = Scheduler(
        config=fast_config(
            engine_enabled=True,
            builtin_worker=False,
            tick_interval=3600.0,
            metrics_enabled=False,
            misfire_grace_seconds=60.0,
        ),
        clock=clock,
        **overrides,
    )
    scheduler.register(noop)
    return scheduler


async def _park_engine(scheduler: Scheduler):
    """Stop the background loop so the test drives ticks explicitly."""
    engine = scheduler._engine
    assert engine is not None
    engine._stop.set()
    if engine._task is not None:
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    return engine


async def test_idle_tick_skips_due_claim_scan() -> None:
    clock = FakeClock(datetime.now(UTC))
    scheduler = _scheduler(clock)
    await scheduler.start()
    engine = await _park_engine(scheduler)
    try:
        await scheduler.schedule_interval(noop, every=3600.0)
        claims = 0
        claim_due = engine._coordinator.claim_due

        async def counting_claim(*args, **kwargs):
            nonlocal claims
            claims += 1
            return await claim_due(*args, **kwargs)

        engine._coordinator.claim_due = counting_claim

        await engine.tick_once(clock.now())
        assert claims == 0
        assert engine.due_claims_skipped == 1
        assert engine.fires_dispatched == 0

        clock.advance(3601.0)
        await engine.tick_once(clock.now())
        assert claims == 1
        assert engine.fires_dispatched == 1
    finally:
        await scheduler.stop(grace=2.0)


async def test_two_engines_sharing_a_store_do_not_double_dispatch() -> None:
    clock = FakeClock(datetime.now(UTC))
    first = _scheduler(clock)
    await first.start()
    engine_a = await _park_engine(first)
    second = _scheduler(
        clock,
        queue=first.queue,
        persistence=first.persistence,
        results=first.results,
    )
    await second.start()
    engine_b = await _park_engine(second)
    try:
        schedule = await first.schedule_interval(noop, every=60.0)
        # Build B's heap before the fire is due: both engines mirror the same
        # schedule and will both see it as due.
        await engine_b.tick_once(clock.now())
        clock.advance(61.0)

        await engine_a.tick_once(clock.now())
        await engine_b.tick_once(clock.now())

        assert engine_a.fires_dispatched == 1
        assert engine_b.fires_dispatched == 0
        page = await first.persistence.list_invocations(
            InvocationFilter(schedule_id=schedule.id), limit=10
        )
        assert len(page.items) == 1
    finally:
        await second.stop(grace=2.0)
        await first.stop(grace=2.0)
