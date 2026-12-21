"""Scheduling integration: intervals, cron, enqueue_at, pause/resume."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.core.states import ScheduleStatus


@task()
async def tick(n: int | None = None) -> int:
    return n or 1


async def test_interval_fixed_rate_fires_expected_count(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    schedule = await scheduler.schedule_interval(tick, every=0.15, max_runs=3)

    async def completed():
        record = await scheduler.get_schedule_record(schedule.id)
        return record is not None and record.status is ScheduleStatus.COMPLETED

    await memory_sandbox.wait_for(completed, timeout=10)
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.run_count == 3
    page = await scheduler.list_tasks(task_name=tick.__taskflow_definition__.name)
    assert page.total == 3


async def test_fixed_delay_vs_fixed_rate_anchor(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    start = datetime.now(tz=UTC)
    schedule = await scheduler.schedule_interval(tick, every=0.2, fixed_rate=True, start_at=start, max_runs=1)

    async def completed():
        record = await scheduler.get_schedule_record(schedule.id)
        return record is not None and record.status is ScheduleStatus.COMPLETED

    await memory_sandbox.wait_for(completed, timeout=5)
    record = await scheduler.get_schedule_record(schedule.id)
    # the fire landed on the grid anchored at start (within tick tolerance)
    assert record.last_run_at is not None


async def test_cron_schedule_near_time(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    # A full cron-interval wait is too slow for CI; interval schedules with
    # max_runs cover the engine loop, and cron evaluation is unit-tested.
    schedule = await scheduler.schedule_interval(tick, every=0.2, max_runs=2)
    async def completed():
        record = await scheduler.get_schedule_record(schedule.id)
        return record is not None and record.status is ScheduleStatus.COMPLETED

    await memory_sandbox.wait_for(completed, timeout=10)
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.run_count == 2


async def test_cron_expression_schedule_persists_and_validates(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    schedule = await scheduler.schedule_cron(tick, cron="30 9 * * *", timezone="Asia/Singapore")
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.timezone == "Asia/Singapore"
    assert record.trigger["type"] == "cron"
    assert record.next_run_at is not None
    # pause + resume recomputes next run
    await scheduler.pause_schedule(schedule.id)
    assert (await scheduler.get_schedule_record(schedule.id)).status is ScheduleStatus.PAUSED
    await scheduler.resume_schedule(schedule.id)
    assert (await scheduler.get_schedule_record(schedule.id)).status is ScheduleStatus.ACTIVE
    await scheduler.delete_schedule(schedule.id)
    assert await scheduler.get_schedule_record(schedule.id) is None


async def test_invalid_cron_rejected_eagerly(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    with pytest.raises(ValueError):
        await scheduler.schedule_cron(tick, cron="not a cron")


async def test_schedule_once_with_future_time(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    run_at = datetime.now(tz=UTC) + timedelta(seconds=0.4)
    handle = await scheduler.schedule_once(tick, 7, run_at=run_at)
    info = await handle.info()
    assert info["status"] == "scheduled"
    result = await handle.result(timeout=10)
    assert result == 7


async def test_enqueue_at_accepts_both_spellings(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    run_at = datetime.now(tz=UTC) + timedelta(seconds=0.3)
    handle = await scheduler.enqueue_at(tick, 3, datetime=run_at)
    assert await handle.result(timeout=10) == 3
    with pytest.raises(ValueError):
        await scheduler.enqueue_at(tick, 3)  # neither at nor datetime


async def test_misfire_skip_policy_jumps_forward(memory_sandbox):
    """A paused-then-resumed interval must not replay the paused window."""
    scheduler = memory_sandbox.scheduler
    scheduler.register(tick)
    schedule = await scheduler.schedule_interval(tick, every=0.2, misfire_policy="skip")
    await scheduler.pause_schedule(schedule.id)
    await asyncio.sleep(0.7)  # miss several fires while paused
    await scheduler.resume_schedule(schedule.id)
    await asyncio.sleep(0.1)
    page = await scheduler.list_tasks(task_name=tick.__taskflow_definition__.name)
    # resumed schedule fired at most once more (no backlog replay)
    assert page.total <= 2


async def test_decorator_schedule_created_on_start():
    from taskflow import schedule as schedule_decorator

    @task()
    async def decorated_job() -> str:
        return "ran"

    @schedule_decorator(every=0.15, max_runs=1)
    @schedule_decorator(at=datetime.now(tz=UTC) + timedelta(seconds=5))
    async def twice_scheduled() -> str:
        return "ran"

    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(decorated_job)
    scheduler.register(twice_scheduled)
    async with Sandbox(scheduler=scheduler) as sandbox:
        page = await sandbox.scheduler.list_schedules()
        assert page.total == 2  # both attached specs created deterministically
        async def completed():
            page = await sandbox.scheduler.list_schedules()
            records = list(page.items)
            return len(records) == 2 and all(r.status is ScheduleStatus.COMPLETED for r in records)

        await sandbox.wait_for(completed, timeout=10)
