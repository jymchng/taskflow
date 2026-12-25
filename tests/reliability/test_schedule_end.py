"""A schedule does not run after its ``end_at``, whatever moved the next run there."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow._utils import to_utc
from taskflow.clock import FakeClock
from taskflow.core.states import ScheduleStatus
from taskflow.persistence.protocols import InvocationFilter

START = datetime(2027, 3, 1, 8, 0, tzinfo=UTC)
HOUR = timedelta(hours=1)
POLICIES = ["skip", "fire_once", "fire_latest", "fire_all"]


@task(name="end_at.noop")
async def noop() -> None: ...


@pytest.fixture
async def scheduler(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Scheduler]:
    """A scheduler whose engine only moves when ticked, on one fake clock."""
    clock = FakeClock(START)
    built = Scheduler(
        config=fast_config(builtin_worker=False, tick_interval=3600.0, misfire_grace_seconds=60.0),
        clock=clock,
    )

    async def now() -> datetime:
        return clock.now()

    monkeypatch.setattr(built.persistence, "now", now)
    built.register(noop)
    await built.start()
    engine: Any = built._engine
    engine._stop.set()
    await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    yield built
    await built.stop(grace=1.0)


async def _run(scheduler: Scheduler, *moments: datetime) -> list[datetime]:
    """Tick at each moment; returns the scheduled times of all runs so far."""
    engine: Any = scheduler._engine
    for moment in moments:
        engine._clock.set(moment)
        engine._due_next_claim = 0.0
        await engine.tick_once(moment)
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)
    return sorted(to_utc(invocation.scheduled_fire_time) for invocation in page.items)


async def _status(scheduler: Scheduler, schedule_id: str) -> ScheduleStatus:
    record = await scheduler.get_schedule_record(schedule_id)
    assert record is not None
    return record.status


@pytest.mark.parametrize("policy", POLICIES)
async def test_no_first_run_after_the_end(scheduler, policy) -> None:
    schedule = await scheduler.schedule_cron(
        noop, cron="0 9 * * *", end_at=START + HOUR / 2, misfire_policy=policy
    )
    assert await _run(scheduler, START + HOUR) == []
    assert await _status(scheduler, schedule.id) is ScheduleStatus.COMPLETED


@pytest.mark.parametrize("policy", POLICIES)
async def test_no_run_after_an_end_that_was_moved_forward(scheduler, policy) -> None:
    schedule = await scheduler.schedule_interval(noop, every=3600.0, misfire_policy=policy)
    assert await _run(scheduler, START + HOUR) == [START + HOUR]
    await schedule.reschedule(end_at=START + HOUR * 1.5)
    assert await _run(scheduler, START + 2 * HOUR, START + 3 * HOUR) == [START + HOUR]
    assert await _status(scheduler, schedule.id) is ScheduleStatus.COMPLETED


async def test_a_run_exactly_at_the_end_still_happens(scheduler) -> None:
    schedule = await scheduler.schedule_interval(noop, every=3600.0, end_at=START + HOUR)
    assert await _run(scheduler, START + HOUR, START + 2 * HOUR) == [START + HOUR]
    assert await _status(scheduler, schedule.id) is ScheduleStatus.COMPLETED


@pytest.mark.parametrize(("policy", "runs"), [("skip", 0), ("fire_once", 1), ("fire_latest", 1)])
async def test_a_run_missed_before_the_end_follows_the_misfire_policy(
    scheduler, policy, runs
) -> None:
    schedule = await scheduler.schedule_interval(
        noop, every=3600.0, end_at=START + HOUR * 1.5, misfire_policy=policy
    )
    assert len(await _run(scheduler, START + 3 * HOUR)) == runs
    assert await _status(scheduler, schedule.id) is ScheduleStatus.COMPLETED
