"""Observability tests for the scheduler engine's introspection surface.

The engine records per-tick timing and dispatch counters (also exposed through
``Scheduler.get_engine_stats`` and the admin API) and emits one structured log
line per tick instead of per-task noise.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow.clock import FakeClock


@task()
async def noop() -> int:
    return 1


@pytest.fixture
async def engine_scheduler():
    clock = FakeClock(datetime.now(UTC))
    scheduler = Scheduler(
        config=fast_config(
            engine_enabled=True,
            builtin_worker=False,
            tick_interval=3600.0,
            metrics_enabled=False,
            misfire_grace_seconds=60.0,
        ),
        clock=clock,
    )
    scheduler.register(noop)
    await scheduler.start()
    engine = scheduler._engine
    assert engine is not None
    # Park the background loop: tests drive ticks explicitly.
    engine._stop.set()
    if engine._task is not None:
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    try:
        yield scheduler, clock
    finally:
        await scheduler.stop(grace=2.0)


def _tick_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if hasattr(record, "scheduler_tick")]


async def test_tick_records_timing_and_dispatch_counters(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    await scheduler.schedule_interval(noop, every=60.0)
    clock.advance(61.0)

    await engine.tick_once(clock.now())

    snapshot = engine.snapshot()
    assert snapshot["ticks"] == 1
    assert snapshot["ticks_failed"] == 0
    assert snapshot["due_schedules"] == 1
    assert snapshot["schedules_processed"] == 1
    assert snapshot["fires_dispatched"] == 1
    assert snapshot["tick_timing_ms"]["last"] >= 0.0
    assert snapshot["tick_timing_ms"]["avg"] == snapshot["tick_timing_ms"]["last"]
    assert snapshot["tick_timing_ms"]["max"] >= snapshot["tick_timing_ms"]["last"]
    assert snapshot["last_tick"]["dispatched"] == 1
    assert snapshot["last_tick"]["due"] == 1
    assert snapshot["last_tick"]["at"] == clock.now().isoformat()

    # The facade exposes the same snapshot to the admin layer.
    assert await scheduler.get_engine_stats() == snapshot
    health = await scheduler.health()
    assert health["engine"]["tick_timing_ms"] == snapshot["tick_timing_ms"]


async def test_tick_log_is_structured_and_not_per_task(
    engine_scheduler, caplog: pytest.LogCaptureFixture
) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    caplog.set_level(logging.DEBUG, logger="taskflow.engine")
    await scheduler.schedule_interval(noop, every=60.0)
    clock.advance(61.0)

    await engine.tick_once(clock.now())

    records = _tick_records(caplog)
    assert len(records) == 1  # one line per tick, never per task
    payload = records[0].scheduler_tick  # type: ignore[attr-defined]
    assert payload["outcome"] == "dispatched"
    assert payload["failed"] is False
    assert payload["dispatched"] == 1
    assert payload["due"] == 1
    assert payload["duration_ms"] >= 0.0
    assert records[0].levelno == logging.INFO

    # An idle tick is still logged, but at DEBUG so a quiet scheduler is silent
    # at the default INFO level.
    caplog.clear()
    await engine.tick_once(clock.now())
    idle = _tick_records(caplog)
    assert len(idle) == 1
    assert idle[0].scheduler_tick["outcome"] == "idle"  # type: ignore[attr-defined]
    assert idle[0].levelno == logging.DEBUG


async def test_misfire_skips_are_counted_by_reason(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    # Move just past midnight, then create a daily cron: the next tick records
    # its first run without a due fire.
    now = clock.now()
    just_after_midnight = (now + timedelta(days=1)).replace(
        hour=0, minute=1, second=0, microsecond=0
    )
    clock.advance((just_after_midnight - now).total_seconds())
    await scheduler.schedule_cron(noop, cron="0 0 * * *", misfire_policy="skip")
    await engine.tick_once(clock.now())
    dispatched = engine.fires_dispatched

    clock.advance(3 * 86400.0 + 120.0)  # three missed midnights, beyond the grace
    await engine.tick_once(clock.now())

    assert engine.fires_dispatched == dispatched  # policy skipped them
    assert engine.misfires >= 1
    assert engine.snapshot()["skipped_by_reason"]["misfire:skip"] == engine.misfires


async def test_overlap_skips_are_counted_by_reason(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    await scheduler.schedule_interval(noop, every=60.0, overlap_policy="forbid")
    clock.advance(61.0)
    await engine.tick_once(clock.now())  # queues one invocation, still active

    clock.advance(60.0)
    await engine.tick_once(clock.now())

    snapshot = engine.snapshot()
    assert snapshot["overlap_skips"] == 1
    assert snapshot["skipped_by_reason"]["overlap:forbid"] == 1


async def test_dispatch_batch_size_limits_claimed_schedules() -> None:
    clock = FakeClock(datetime.now(UTC))
    scheduler = Scheduler(
        config=fast_config(
            engine_enabled=True,
            builtin_worker=False,
            tick_interval=3600.0,
            metrics_enabled=False,
            dispatch_batch_size=3,
            misfire_grace_seconds=60.0,
        ),
        clock=clock,
    )
    scheduler.register(noop)
    await scheduler.start()
    engine = scheduler._engine
    assert engine is not None
    engine._stop.set()
    if engine._task is not None:
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    try:
        for _ in range(10):
            await scheduler.schedule_interval(noop, every=60.0)
        clock.advance(61.0)
        await engine.tick_once(clock.now())
        assert engine.snapshot()["due_schedules"] == 3  # capped by batch size
    finally:
        await scheduler.stop(grace=2.0)
