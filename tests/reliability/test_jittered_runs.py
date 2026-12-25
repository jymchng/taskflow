"""Every slot of a jittered schedule runs once, at the time that was announced."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import CompositeTrigger, Scheduler, task
from taskflow._utils import to_utc
from taskflow.clock import FakeClock
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.schedules import ScheduleSpec
from taskflow.scheduler.triggers import trigger_to_spec

START = datetime(2027, 3, 1, 8, 0, tzinfo=UTC)
SLOTS = 20


@task(name="jitter.noop")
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


@pytest.mark.parametrize("policy", ["skip", "fire_once", "fire_latest", "fire_all"])
@pytest.mark.parametrize("composite", [False, True], ids=["interval", "composite"])
async def test_every_slot_runs_once_at_its_announced_time(scheduler, policy, composite) -> None:
    random.seed(394)  # the jitter
    # The jitter is far longer than the grace period: a run that is only
    # waiting for its shifted time is not late.
    trigger: Any = IntervalTrigger(every=300.0, jitter=240.0)
    if composite:
        trigger = CompositeTrigger(operator="or", triggers=(trigger,))
    schedule = await scheduler._create_schedule(
        "jitter.noop", ScheduleSpec(trigger=trigger_to_spec(trigger), misfire_policy=policy)
    )

    engine: Any = scheduler._engine
    announced = set()
    now = START
    while now < START + timedelta(seconds=300 * (SLOTS + 1)):
        record = await scheduler.get_schedule_record(schedule.id)
        announced.add(to_utc(record.next_run_at))
        now = engine._clock.advance(5.0)
        engine._due_next_claim = 0.0
        await engine.tick_once(now)

    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    fired = sorted(to_utc(invocation.scheduled_fire_time) for invocation in page.items)
    slots = [int((fire - START).total_seconds() // 300) for fire in fired]
    assert slots == list(range(1, SLOTS + 1))
    assert set(fired) <= announced
    assert engine.misfires == 0


@pytest.mark.parametrize(("policy", "runs"), [("skip", 0), ("fire_once", 1), ("fire_latest", 1)])
async def test_a_late_jittered_run_is_still_a_misfire(scheduler, policy, runs) -> None:
    random.seed(394)
    schedule = await scheduler.schedule_interval(
        noop, every=3600.0, jitter=240.0, misfire_policy=policy
    )
    engine: Any = scheduler._engine
    for lateness in (0, 61):  # the first run on time, the second too late
        record = await scheduler.get_schedule_record(schedule.id)
        await engine.tick_once(to_utc(record.next_run_at) + timedelta(seconds=lateness))
        engine._due_next_claim = 0.0
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    assert len(page.items) == 1 + runs
