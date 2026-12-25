"""Composite triggers whose members run out of fires, alone and in the engine."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import CompositeTrigger, Scheduler, task
from taskflow.backends import sqlite as sqlite_backend
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.clock import FakeClock
from taskflow.core.states import ScheduleStatus
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.calendar import CalendarRule, CalendarTrigger
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.schedules import ScheduleSpec
from taskflow.scheduler.triggers import build_trigger, trigger_to_spec

DAY = datetime(2027, 3, 1, tzinfo=UTC)
HOURLY = CronTrigger("0 * * * *")
# Fires once, at 03:00 on DAY.
LAST = CalendarTrigger(CalendarRule.on_dates([DAY.date()], [time(3)]), timezone="UTC")


def both(*members: Any, exclude: tuple[Any, ...] = ()) -> CompositeTrigger:
    return CompositeTrigger(operator="and", triggers=members, exclude=exclude)


def either(*members: Any, exclude: tuple[Any, ...] = ()) -> CompositeTrigger:
    return CompositeTrigger(operator="or", triggers=members, exclude=exclude)


def hours(trigger: Any, *, start: float = 1.5, limit: int = 4) -> list[float]:
    """Fire times in hours after DAY; shorter than *limit* means it ended."""
    found: list[float] = []
    cursor = DAY + timedelta(hours=start)
    while len(found) < limit:
        nxt = trigger.next_fire_time(after=cursor, anchor=DAY)
        if nxt is None:
            break
        assert nxt > cursor
        cursor = nxt
        found.append((cursor - DAY).total_seconds() / 3600)
    return found


@pytest.mark.parametrize(
    ("trigger", "expected"),
    [
        (both(HOURLY, LAST), [3]),
        (both(LAST, HOURLY), [3]),
        (both(HOURLY, LAST, exclude=(CronTrigger("0 3 * * *"),)), []),
        (either(LAST, CronTrigger("30 5 * * *")), [3, 5.5, 29.5, 53.5]),
        (either(LAST, LAST), [3]),
        (either(HOURLY, exclude=(LAST,)), [2, 4, 5, 6]),
        # Nested: the inner composite is the member that runs out.
        (either(both(HOURLY, LAST), CronTrigger("30 5 * * *")), [3, 5.5, 29.5, 53.5]),
        (both(HOURLY, either(LAST, LAST)), [3]),
        (both(HOURLY, both(HOURLY, LAST)), [3]),
        (either(HOURLY, exclude=(both(HOURLY, LAST),)), [2, 4, 5, 6]),
    ],
)
def test_exhausted_members(trigger: CompositeTrigger, expected: list[float]) -> None:
    assert hours(trigger) == expected
    assert hours(build_trigger(trigger_to_spec(trigger))) == expected


def test_exclusions_of_a_nested_composite_are_respected() -> None:
    not_at_three = either(HOURLY, exclude=(CronTrigger("0 3 * * *"),))
    assert hours(both(not_at_three, CronTrigger("0 3,4 * * *")), limit=2) == [4, 28]
    # Excluding "every hour except 03:00" leaves 03:00.
    assert hours(either(HOURLY, exclude=(not_at_three,)), limit=2) == [3, 27]


@task(name="composite_exhausted.noop")
async def noop() -> None: ...


@pytest.fixture(params=["memory", "sqlite"])
async def parked(request: Any, tmp_path: Any, monkeypatch: Any) -> AsyncIterator[Any]:
    """A scheduler on a fixed clock, and a function that ticks it at a time."""
    now = [DAY]
    monkeypatch.setattr(sqlite_backend, "_db_now", lambda conn=None: now[0].timestamp())
    clock = FakeClock(DAY)
    config = fast_config(builtin_worker=False, tick_interval=3600.0)
    stores: dict[str, Any] = {}
    if request.param == "sqlite":
        path = tmp_path / "composite.sqlite3"
        stores = {
            "queue": SQLiteQueue(path),
            "persistence": SQLitePersistence(path),
            "results": SQLiteResultStore(path),
            "coordination": SQLiteCoordination(path),
        }
    else:
        from taskflow.backends.memory import MemoryPersistence

        async def memory_now(self: Any) -> datetime:
            return now[0]

        monkeypatch.setattr(MemoryPersistence, "now", memory_now)
    scheduler = Scheduler(config=config, clock=clock, **stores)
    scheduler.register(noop)
    await scheduler.start()
    engine: Any = scheduler._engine
    engine._stop.set()
    await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)

    async def tick(hour: float) -> None:
        now[0] = DAY + timedelta(hours=hour)
        engine._due_next_claim = 0.0
        await engine.tick_once(now[0])

    yield scheduler, tick
    await scheduler.stop(grace=1.0)


async def _fires(scheduler: Scheduler) -> int:
    return (await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)).total


@pytest.mark.parametrize("nested", [False, True])
async def test_engine_completes_an_exhausted_and_schedule(parked: Any, nested: bool) -> None:
    scheduler, tick = parked
    trigger = both(HOURLY, LAST)
    spec = ScheduleSpec(trigger=trigger_to_spec(either(trigger) if nested else trigger))
    schedule = await scheduler._create_schedule_named(noop, spec)
    assert schedule.next_run_at == DAY + timedelta(hours=3)

    await tick(3)
    record = await scheduler.get_schedule_record(schedule.id)
    assert (await _fires(scheduler), record.run_count) == (1, 1)
    assert record.status is ScheduleStatus.COMPLETED

    engine = scheduler._engine
    due = engine.due_schedules
    for hour in (4, 5, 30):
        await tick(hour)
    assert engine.due_schedules == due, "a finished schedule must not be claimed again"
    assert await _fires(scheduler) == 1


async def test_engine_keeps_an_or_schedule_with_a_member_left(parked: Any) -> None:
    scheduler, tick = parked
    spec = ScheduleSpec(trigger=trigger_to_spec(either(LAST, CronTrigger("30 5 * * *"))))
    schedule = await scheduler._create_schedule_named(noop, spec)
    await tick(3)
    await tick(5.5)
    record = await scheduler.get_schedule_record(schedule.id)
    assert (await _fires(scheduler), record.status) == (2, ScheduleStatus.ACTIVE)
    assert record.next_run_at == DAY + timedelta(hours=29.5)


async def test_schedule_that_can_never_fire_stays_idle(parked: Any) -> None:
    scheduler, tick = parked
    past = CalendarTrigger(CalendarRule.on_dates([date(2020, 1, 1)], [time(3)]), timezone="UTC")
    spec = ScheduleSpec(trigger=trigger_to_spec(both(HOURLY, past)))
    schedule = await scheduler._create_schedule_named(noop, spec)
    await tick(3)
    assert schedule.next_run_at is None
    assert scheduler._engine.due_schedules == 0
