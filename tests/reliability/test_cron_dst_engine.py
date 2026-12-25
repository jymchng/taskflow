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
