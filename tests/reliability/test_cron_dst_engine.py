"""The engine through the repeated hour of a clock change (New York, 2027-11-07)."""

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
from taskflow.persistence.protocols import InvocationFilter

SECOND_PASS = datetime(2027, 11, 7, 6, 0, tzinfo=UTC)


@task(name="cron_dst.noop")
async def noop() -> None: ...


@pytest.fixture
async def scheduler() -> AsyncIterator[Scheduler]:
    built = Scheduler(
        config=fast_config(builtin_worker=False, tick_interval=3600.0, misfire_grace_seconds=60.0),
        clock=FakeClock(),
    )
    built.register(noop)
    await built.start()
    engine: Any = built._engine
    engine._stop.set()
    await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    yield built
    await built.stop(grace=1.0)


@pytest.mark.parametrize("seconds", ["", " 0"], ids=["builtin", "croniter"])
@pytest.mark.parametrize("already_running", [True, False])
@pytest.mark.parametrize(("expression", "in_second_pass"), [("*/15 * * * *", 4), ("30 1 * * *", 0)])
async def test_repeated_hour_fires_each_instant_once(
    scheduler, seconds, already_running, expression, in_second_pass
) -> None:
    if seconds:
        pytest.importorskip("croniter")
    schedule = await scheduler.schedule_cron(
        noop, cron=expression + seconds, timezone="America/New_York"
    )
    record = await scheduler.get_schedule_record(schedule.id)
    start = (
        SECOND_PASS - timedelta(hours=1) if already_running else SECOND_PASS + timedelta(minutes=5)
    )
    # As created at *start*: the schedule's first evaluation is its next fire.
    trigger = scheduler._engine._triggers.get(record.trigger, record.timezone)
    record.next_run_at = trigger.next_fire_time(after=start)
    await scheduler.persistence.save_schedule(record)
    scheduler._note_schedule_saved(record)

    engine: Any = scheduler._engine
    now, next_runs = start, []
    while now < SECOND_PASS + timedelta(minutes=59):
        engine._due_next_claim = 0.0
        await engine.tick_once(now)
        due = to_utc((await scheduler.get_schedule_record(schedule.id)).next_run_at)
        assert due > now
        if not next_runs or due != next_runs[-1]:
            next_runs.append(due)
        now += timedelta(seconds=5)
    assert next_runs == sorted(next_runs)

    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    fired = [invocation.scheduled_fire_time for invocation in page.items]
    assert len(fired) == len(set(fired))
    expected = in_second_pass if already_running else max(0, in_second_pass - 1)
    assert len([f for f in fired if f >= SECOND_PASS]) == expected


@pytest.mark.parametrize(
    ("expression", "last_run", "back", "owed", "upcoming"),
    [
        # Forward at 07:00 UTC: the skipped hour adds no runs to the backlog.
        ("*/30 * * * *", "03-14 06:30", "03-14 08:10", ["07:00", "07:30", "08:00"], "03-14 08:30"),
        ("30 2 * * *", "03-13 07:30", "03-14 08:10", ["07:30"], "03-15 06:30"),
        # Back at 06:00 UTC: both passes are owed, a fixed local time only once.
        (
            "*/30 * * * *",
            "11-07 05:00",
            "11-07 07:10",
            ["05:30", "06:00", "06:30", "07:00"],
            "11-07 07:30",
        ),
        ("30 1 * * *", "11-06 05:30", "11-07 07:10", ["05:30"], "11-08 06:30"),
    ],
)
@pytest.mark.parametrize("policy", ["skip", "fire_once", "fire_latest", "fire_all"])
async def test_downtime_across_a_clock_change(
    scheduler, policy, expression, last_run, back, owed, upcoming
) -> None:
    def at(text: str) -> datetime:
        return datetime.fromisoformat(f"2027-{text}").replace(tzinfo=UTC)

    schedule = await scheduler.schedule_cron(
        noop, cron=expression, timezone="America/New_York", misfire_policy=policy
    )
    record = await scheduler.get_schedule_record(schedule.id)
    runs = [at(f"{back[:5]} {time}") for time in owed]
    record.last_run_at, record.next_run_at = at(last_run), runs[0]
    await scheduler.persistence.save_schedule(record)
    scheduler._note_schedule_saved(record)

    engine: Any = scheduler._engine
    engine._due_next_claim = 0.0
    await engine.tick_once(at(back))

    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    fired = sorted(invocation.scheduled_fire_time for invocation in page.items)
    expected = {
        "skip": [],
        "fire_once": [at(back)],
        "fire_latest": runs[-1:],
        "fire_all": runs,
    }
    assert fired == expected[policy]
    assert to_utc((await scheduler.get_schedule_record(schedule.id)).next_run_at) == at(upcoming)
