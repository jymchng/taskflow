"""First fires that the engine picks up late are misfires, never dropped.

A schedule that has never run has no ``last_run_at``; its persisted
``next_run_at`` is the only record of the fire it owes.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, time, timedelta
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.clock import FakeClock
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.calendar import CalendarRule
from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.schedules import ScheduleSpec
from taskflow.scheduler.triggers import trigger_to_spec

GRACE = 60.0


@task(name="late_first_fire.noop")
async def noop() -> str:
    return "ran"


@pytest.fixture
async def parked() -> AsyncIterator[Scheduler]:
    """A started scheduler whose engine only moves when the test ticks it."""
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False, tick_interval=3600.0, misfire_grace_seconds=GRACE),
        clock=FakeClock(),
    )
    scheduler.register(noop)
    await scheduler.start()
    engine = scheduler._engine
    assert engine is not None and engine._task is not None
    engine._stop.set()
    await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    try:
        yield scheduler
    finally:
        await scheduler.stop(grace=1.0)


async def _create(scheduler: Scheduler, kind: str, **options: Any) -> Any:
    """Create one never-run schedule and return its persisted record."""
    if kind == "once":
        await scheduler.schedule_once(
            noop, run_at=datetime.now(UTC) + timedelta(hours=1), **options
        )
    elif kind == "cron":
        await scheduler.schedule_cron(noop, cron="0 3 * * *", **options)
    elif kind == "calendar":
        await scheduler.schedule_calendar(noop, rule=CalendarRule.daily([time(3, 0)]), **options)
    else:
        trigger = IntervalTrigger(
            every=86400.0,
            fixed_rate=kind != "fixed_delay",
            jitter=600.0 if kind == "jittered" else 0.0,
        )
        await scheduler._create_schedule_named(
            noop, ScheduleSpec(trigger=trigger_to_spec(trigger), **options)
        )
    return (await scheduler.list_schedules()).items[0]


async def _tick(scheduler: Scheduler, now: datetime) -> int:
    """Tick at *now* with an authoritative claim; return fires dispatched."""
    engine = scheduler._engine
    assert engine is not None
    before = engine.fires_dispatched
    engine._due_next_claim = 0.0
    await engine.tick_once(now)
    return engine.fires_dispatched - before


async def _invocations(scheduler: Scheduler) -> list[Any]:
    return (await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)).items


KINDS = ["once", "cron", "calendar", "fixed_rate", "fixed_delay", "jittered"]


@pytest.mark.parametrize("late", [0.0, 5.0, 3600.0])
@pytest.mark.parametrize("kind", KINDS)
async def test_first_fire_is_dispatched_exactly_once(
    parked: Scheduler, kind: str, late: float
) -> None:
    due = (await _create(parked, kind)).next_run_at
    assert await _tick(parked, due - timedelta(seconds=1)) == 0

    now = due + timedelta(seconds=late)
    assert await _tick(parked, now) == 1
    assert await _tick(parked, now + timedelta(seconds=1)) == 0
    assert await _tick(parked, now + timedelta(seconds=GRACE * 2)) == 0

    [invocation] = await _invocations(parked)
    assert invocation.status is TaskState.QUEUED


@pytest.mark.parametrize("kind", KINDS)
async def test_late_first_fire_under_skip_is_dropped_and_counted(
    parked: Scheduler, kind: str
) -> None:
    record = await _create(parked, kind, misfire_policy="skip")
    now = record.next_run_at + timedelta(hours=1)
    assert await _tick(parked, now) == 0
    assert parked._engine is not None and parked._engine.misfires == 1

    after = await parked.get_schedule_record(record.id)
    assert after is not None
    if kind == "once":
        assert after.status is ScheduleStatus.COMPLETED
        # The handle settles instead of waiting for a fire that never comes.
        [invocation] = await _invocations(parked)
        assert invocation.status is TaskState.CANCELLED
    else:
        assert after.status is ScheduleStatus.ACTIVE
        assert after.next_run_at > now


@pytest.mark.parametrize("state", [TaskState.CANCELLED, TaskState.SUCCEEDED, TaskState.RUNNING])
async def test_reclaimed_one_shot_does_not_restart_its_invocation(
    parked: Scheduler, state: TaskState
) -> None:
    """A crash between dispatch and release leaves the schedule due again."""
    record = await _create(parked, "once")
    invocation_id = record.options["invocation_id"]
    await parked.persistence.update_invocation_fields(invocation_id, {"status": state})

    assert await _tick(parked, record.next_run_at + timedelta(hours=1)) == 0
    [invocation] = await _invocations(parked)
    assert invocation.status is state
    after = await parked.get_schedule_record(record.id)
    assert after is not None and after.status is ScheduleStatus.COMPLETED


@pytest.mark.parametrize("kind", ["once", "interval"])
async def test_first_fire_missed_during_restart_runs_once(tmp_path: Any, kind: str) -> None:
    path = tmp_path / "late.sqlite3"
    ran: list[int] = []

    @task(name="late_first_fire.job")
    async def job() -> None:
        ran.append(1)

    def build() -> Scheduler:
        scheduler = Scheduler(
            config=fast_config(),
            queue=SQLiteQueue(path),
            persistence=SQLitePersistence(path),
            results=SQLiteResultStore(path),
            coordination=SQLiteCoordination(path),
        )
        scheduler.register(job)
        return scheduler

    first = build()
    await first.start()
    start = datetime.now(UTC) + timedelta(seconds=0.5)
    if kind == "once":
        await first.schedule_once(job, run_at=start)
    else:
        await first.schedule_interval(job, every=3600.0, start_at=start - timedelta(hours=1))
    await first.stop(grace=1.0)
    assert ran == []
    await asyncio.sleep(2.0)

    second = build()
    await second.start()
    try:
        await asyncio.sleep(1.0)
        assert ran == [1]
    finally:
        await second.stop(grace=1.0)
