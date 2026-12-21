"""Scheduler engine tick benchmark: measure, print, record (never assert claims).

Run with: pytest tests/performance/test_perf_scheduler.py -m perf -s

Builds a realistic mix of 1,000 persisted schedules (cron in several
timezones, interval, one-shot) on memory backends with an injected fake clock,
then times engine ticks with no sleeping. Numbers are environment-dependent;
each run must report before/after on the same machine.
"""

from __future__ import annotations

import asyncio
import statistics
import time
from datetime import UTC, datetime, timedelta

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow.clock import FakeClock

pytestmark = pytest.mark.perf


@task()
async def noop() -> int:
    return 1


async def _park_engine(scheduler: Scheduler) -> None:
    """Stop the background tick loop so the benchmark drives ticks itself."""
    engine = scheduler._engine
    assert engine is not None
    engine._stop.set()
    if engine._task is not None:
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)


async def _build_scheduler(count: int = 1000) -> tuple[Scheduler, FakeClock]:
    clock = FakeClock(datetime.now(UTC))
    scheduler = Scheduler(
        config=fast_config(
            engine_enabled=True,
            builtin_worker=False,
            tick_interval=3600.0,
            metrics_enabled=False,
        ),
        clock=clock,
    )
    scheduler.register(noop)
    await scheduler.start()
    await _park_engine(scheduler)

    now = clock.now()
    cron_timezones = ("UTC", "Europe/Berlin", "America/New_York", "Asia/Kolkata")
    for i in range(count * 2 // 5):
        await scheduler.schedule_cron(noop, cron="* * * * *", timezone=cron_timezones[i % 4])
    for i in range(count * 3 // 10):
        await scheduler.schedule_interval(noop, every=60.0, fixed_rate=bool(i % 2))
    for i in range(count * 3 // 10):
        await scheduler.schedule_once(noop, run_at=now + timedelta(seconds=30 + i))
    return scheduler, clock


async def _tick_times(
    scheduler: Scheduler, clock: FakeClock, *, warmup: int = 5, ticks: int = 15
) -> list[float]:
    engine = scheduler._engine
    assert engine is not None
    for _ in range(warmup):
        clock.advance(60.0)
        await engine.tick_once(clock.now())
    times: list[float] = []
    for _ in range(ticks):
        clock.advance(60.0)
        now = clock.now()
        started = time.perf_counter()
        await engine.tick_once(now)
        times.append(time.perf_counter() - started)
    return times


async def test_engine_tick_with_1000_schedules() -> None:
    scheduler, clock = await _build_scheduler()
    engine = scheduler._engine
    assert engine is not None
    try:
        processed_before = engine.schedules_processed
        times = await _tick_times(scheduler, clock)
        processed = engine.schedules_processed - processed_before
    finally:
        await scheduler.stop(grace=2.0)

    median = statistics.median(times)
    per_tick = processed / len(times)
    print(
        f"\n[bench] scheduler tick (1000 schedules, memory): "
        f"median {median * 1000:.2f} ms/tick, "
        f"mean {statistics.mean(times) * 1000:.2f} ms, "
        f"p90 {sorted(times)[int(len(times) * 0.9)] * 1000:.2f} ms, "
        f"{per_tick / median:.0f} schedules/s (median-based)"
    )
    # Sanity floor only (machine-independent), not a performance claim.
    assert processed > 0
    assert median < 1.0
