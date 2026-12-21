"""Shared harness for the scheduler tick benchmark and its regression check.

Builds a realistic mix of persisted schedules (cron in several timezones,
interval, one-shot) on memory backends with an injected fake clock, parks the
background engine loop, and measures ticks without sleeping. Both wall-clock
and process CPU time are returned: wall clock reflects the shared machine's
load, CPU time is the stable metric for regression thresholds.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta

from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow.clock import FakeClock


@task()
async def noop() -> int:
    return 1


async def park_engine(scheduler: Scheduler) -> None:
    """Stop the background tick loop so the harness drives ticks itself."""
    engine = scheduler._engine
    assert engine is not None
    engine._stop.set()
    if engine._task is not None:
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)


async def build_scheduler(count: int = 1000) -> tuple[Scheduler, FakeClock]:
    """A started Scheduler with *count* persisted schedules and a fake clock."""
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
    await park_engine(scheduler)

    now = clock.now()
    cron_timezones = ("UTC", "Europe/Berlin", "America/New_York", "Asia/Kolkata")
    for i in range(count * 2 // 5):
        await scheduler.schedule_cron(noop, cron="* * * * *", timezone=cron_timezones[i % 4])
    for i in range(count * 3 // 10):
        await scheduler.schedule_interval(noop, every=60.0, fixed_rate=bool(i % 2))
    for i in range(count * 3 // 10):
        await scheduler.schedule_once(noop, run_at=now + timedelta(seconds=30 + i))
    return scheduler, clock


async def measure_ticks(
    scheduler: Scheduler,
    clock: FakeClock,
    *,
    warmup: int = 5,
    ticks: int = 15,
) -> tuple[list[float], list[float]]:
    """Drive ticks on the fake clock; return (wall seconds, CPU seconds)."""
    engine = scheduler._engine
    assert engine is not None
    for _ in range(warmup):
        clock.advance(60.0)
        await engine.tick_once(clock.now())
    wall: list[float] = []
    cpu: list[float] = []
    for _ in range(ticks):
        clock.advance(60.0)
        now = clock.now()
        wall_started = time.perf_counter()
        cpu_started = time.process_time()
        await engine.tick_once(now)
        wall.append(time.perf_counter() - wall_started)
        cpu.append(time.process_time() - cpu_started)
    return wall, cpu
