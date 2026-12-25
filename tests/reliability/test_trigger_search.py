"""Searches for the next run that end, fail or reach far do not lose runs."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, time, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import CompositeTrigger, Scheduler, task
from taskflow._utils import to_utc
from taskflow.clock import FakeClock
from taskflow.core.states import ScheduleStatus
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler import composite
from taskflow.scheduler.calendar import CalendarRule, CalendarTrigger
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.schedules import ScheduleSpec
from taskflow.scheduler.triggers import build_trigger, trigger_to_spec

POLICIES = ["skip", "fire_once", "fire_latest", "fire_all"]
MINUTE = timedelta(minutes=1)


@task(name="search.noop")
async def noop() -> None: ...


@pytest.fixture
async def scheduler(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Scheduler]:
    """A scheduler whose engine only moves when ticked, on one fake clock."""
    clock = FakeClock()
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


async def _create(scheduler: Scheduler, trigger: Any, at: datetime, **options: Any) -> str:
    engine: Any = scheduler._engine
    engine._clock.set(at)
    spec = ScheduleSpec(trigger=trigger_to_spec(trigger), **options)
    return (await scheduler._create_schedule("search.noop", spec)).id


async def _run(scheduler: Scheduler, *moments: datetime) -> list[datetime]:
    """Tick at each moment; returns the scheduled times of all runs so far."""
    engine: Any = scheduler._engine
    for moment in moments:
        engine._clock.set(moment)
        engine._due_next_claim = 0.0
        await engine.tick_once(moment)
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    return sorted(to_utc(invocation.scheduled_fire_time) for invocation in page.items)


async def _record(scheduler: Scheduler, schedule_id: str) -> Any:
    return await scheduler.get_schedule_record(schedule_id)


# -- long exclusions -------------------------------------------------------------
@pytest.mark.parametrize("zone", ["UTC", "America/New_York"])
async def test_a_long_exclusion_does_not_end_the_schedule(scheduler, zone) -> None:
    tz = ZoneInfo(zone)
    trigger = CompositeTrigger(
        operator="or",
        triggers=(CronTrigger("* * * * *", timezone=zone),),
        exclude=(CronTrigger("* * 20-31 12 *", timezone=zone),),
    )
    last = datetime(2026, 12, 19, 23, 59, tzinfo=tz).astimezone(UTC)
    schedule_id = await _create(scheduler, trigger, last - MINUTE)
    assert await _run(scheduler, last) == [last]
    record = await _record(scheduler, schedule_id)
    assert record.status is ScheduleStatus.ACTIVE
    assert to_utc(record.next_run_at) == datetime(2027, 1, 1, tzinfo=tz)


@pytest.mark.parametrize("policy", POLICIES)
async def test_a_search_that_gives_up_pauses_after_the_due_run(
    scheduler, policy, monkeypatch, caplog
) -> None:
    monkeypatch.setattr(composite, "_MAX_ITERATIONS", 50)
    start = datetime(2027, 3, 1, 8, 0, tzinfo=UTC)
    trigger = CompositeTrigger(  # the interval cannot be passed over in large steps
        operator="or",
        triggers=(IntervalTrigger(every=60.0),),
        exclude=(CronTrigger("2-59 8 * * *"), CronTrigger("* 9-23 * * *")),
    )
    schedule_id = await _create(scheduler, trigger, start, misfire_policy=policy)
    assert await _run(scheduler, start + MINUTE, start + 5 * MINUTE) == [start + MINUTE]
    record = await _record(scheduler, schedule_id)
    assert (record.status, record.run_count) == (ScheduleStatus.PAUSED, 1)
    assert schedule_id in caplog.text and "gave up" in caplog.text


# -- the run after a due one -------------------------------------------------------
@pytest.mark.parametrize("policy", POLICIES)
async def test_the_last_run_of_a_cron_with_a_year_happens(scheduler, policy) -> None:
    pytest.importorskip("croniter")
    due = datetime(2027, 1, 1, tzinfo=UTC)
    trigger = CronTrigger("0 0 1 1 * 0 2027")
    schedule_id = await _create(scheduler, trigger, due - MINUTE, misfire_policy=policy)
    assert await scheduler.preview_schedule(schedule_id) == [due]
    assert await _run(scheduler, due, due + MINUTE) == [due]
    assert (await _record(scheduler, schedule_id)).status is ScheduleStatus.COMPLETED


async def test_a_cron_whose_years_are_over_is_refused(scheduler) -> None:
    pytest.importorskip("croniter")
    with pytest.raises(ValueError):
        await scheduler.schedule_cron(noop, cron="0 0 1 1 * 0 2020")


class _FailsAfter:
    """A custom trigger that fires hourly and raises once *until* has passed."""

    def __init__(self, until: datetime) -> None:
        self.until = until

    def next_fire_time(self, *, after: datetime, **_: Any) -> datetime:
        if to_utc(after) >= self.until:
            raise RuntimeError("no table for that year")
        return to_utc(after).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("ran_before", [True, False])
async def test_an_error_of_any_trigger_keeps_the_due_run(
    scheduler, policy, ran_before, monkeypatch, caplog
) -> None:
    start = datetime(2027, 3, 1, 8, 0, tzinfo=UTC)
    hour = timedelta(hours=1)
    due = start + (2 * hour if ran_before else hour)
    schedule_id = await _create(
        scheduler, IntervalTrigger(every=3600.0), start, misfire_policy=policy
    )
    engine: Any = scheduler._engine
    failing = SimpleNamespace(get=lambda *_: _FailsAfter(due))
    monkeypatch.setattr(engine, "_triggers", failing)
    ran = await _run(scheduler, start + hour) if ran_before else []
    assert await _run(scheduler, due, due + MINUTE) == [*ran, due]
    assert (await _record(scheduler, schedule_id)).status is ScheduleStatus.PAUSED
    assert "no table for that year" in caplog.text


# -- far dates and stored timezones --------------------------------------------------
async def test_explicit_dates_run_however_far_ahead(scheduler) -> None:
    rule = CalendarRule.on_dates([date(2099, 12, 31), date(2098, 1, 1)], [time(23), time(4)])
    start = datetime(2026, 12, 25, tzinfo=UTC)
    schedule_id = await _create(scheduler, CalendarTrigger(rule), start)
    record = await _record(scheduler, schedule_id)
    assert to_utc(record.next_run_at) == datetime(2098, 1, 1, 4, tzinfo=UTC)
    trigger = CalendarTrigger(
        CalendarRule(times=rule.times, dates=rule.dates, exclude_dates=(date(2098, 1, 1),))
    )
    assert trigger.next_fire_time(after=start) == datetime(2099, 12, 31, 4, tzinfo=UTC)


def test_a_zoneinfo_keeps_its_name_when_stored() -> None:
    zone = ZoneInfo("America/New_York")
    after = datetime(2026, 12, 25, tzinfo=UTC)
    trigger = CompositeTrigger(
        operator="or",
        triggers=(
            CronTrigger("0 9 * * *", timezone=zone),
            CalendarTrigger(CalendarRule.daily([time(10)]), timezone=zone),
        ),
    )
    rebuilt = build_trigger(trigger_to_spec(trigger))
    assert rebuilt.next_fire_time(after=after) == datetime(2026, 12, 25, 14, tzinfo=UTC)
    assert trigger_to_spec(CronTrigger("0 9 * * *", timezone=UTC))["timezone"] == "UTC"


def test_a_timezone_without_a_name_is_refused() -> None:
    fixed = timezone(timedelta(hours=-5))
    with pytest.raises(ValueError, match="IANA"):
        trigger_to_spec(CronTrigger("0 9 * * *", timezone=fixed))
