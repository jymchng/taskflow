"""Integration: scheduling reliability (PRD 4 / SCH-005..010) — revisions,
overlap policies, previews, event-driven schedules."""

from __future__ import annotations

import asyncio
import itertools
from datetime import UTC, datetime, timedelta

import pytest


@pytest.mark.integration
async def test_schedule_revision_bumps_on_update(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def periodic() -> str:
        return "ok"

    schedule = await scheduler.schedule_interval(periodic, every=3600)
    record = await scheduler.get_schedule_record(schedule.id)
    revision_before = record.revision
    await scheduler.pause_schedule(schedule.id)
    await scheduler.resume_schedule(schedule.id)
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.revision > revision_before


@pytest.mark.integration
async def test_pause_invalidates_in_flight_advancement(memory_sandbox) -> None:
    """A schedule paused while claimed discards the engine's advancement (SCH-005)."""
    scheduler = memory_sandbox.scheduler
    persistence = scheduler.persistence

    @scheduler.task()
    async def work() -> str:
        return "ok"

    schedule = await scheduler.schedule_interval(work, every=3600)
    # Force the schedule due so an "intruder" scheduler can claim it.
    from taskflow._utils import to_utc

    record = await scheduler.get_schedule_record(schedule.id)
    record.next_run_at = to_utc(datetime.now(tz=UTC) - timedelta(seconds=1))
    await persistence.save_schedule(record)
    claimed = await persistence.claim_due_schedules(
        now=datetime.now(tz=UTC), scheduler_id="intruder", lease_seconds=60
    )
    assert [s.id for s in claimed] == [schedule.id]
    claimed_revision = claimed[0].revision
    # The engine's claim is stale once pause() bumps the revision.
    await scheduler.pause_schedule(schedule.id)
    released = await persistence.release_schedule_claim(
        schedule.id,
        scheduler_id="intruder",
        next_run_at=datetime.now(tz=UTC) + timedelta(hours=1),
        run_count=5,
        last_run_at=datetime.now(tz=UTC),
        expected_revision=claimed_revision,
    )
    assert released is False
    fresh = await scheduler.get_schedule_record(schedule.id)
    assert fresh.status.value == "paused"
    assert fresh.run_count == 0  # advancement discarded


@pytest.mark.integration
@pytest.mark.parametrize("policy", ["forbid", "coalesce"])
async def test_overlap_forbid_and_coalesce_skip_when_busy(memory_sandbox, policy: str) -> None:
    """Overlap policies gate dispatch while a prior execution is active (SCH-008)."""
    scheduler = memory_sandbox.scheduler
    persistence = scheduler.persistence
    release = asyncio.Event()

    @scheduler.task()
    async def blocker() -> str:
        await release.wait()
        return "done"

    schedule = await scheduler.schedule_interval(blocker, every=3600, overlap_policy=policy)
    # Fire once through the engine path: create an active invocation manually
    # linked to the schedule, then drive a second due fire.
    from taskflow.core.invocation import TaskInvocation
    from taskflow.core.states import TaskState

    active = TaskInvocation(
        id="inv-active",
        task_name="test_overlap_forbid_and_coalesce_skip_when_busy.<locals>.blocker",
        status=TaskState.RUNNING,
        created_at=datetime.now(tz=UTC),
        schedule_id=schedule.id,
    )
    await persistence.save_invocation(active)
    # Make the schedule due now and tick the engine by hand.
    record = await scheduler.get_schedule_record(schedule.id)
    engine = scheduler._engine
    await engine._fire_schedule(record, datetime.now(tz=UTC))
    # The active run blocks the fire: no new invocation for this schedule.
    from taskflow.persistence.protocols import InvocationFilter

    page = await persistence.list_invocations(
        InvocationFilter(schedule_id=schedule.id),
        limit=10,
    )
    ids = [inv.id for inv in page.items]
    assert ids == ["inv-active"], f"overlap policy {policy} dispatched while busy: {ids}"
    assert engine.overlap_skips >= 1
    release.set()


@pytest.mark.integration
async def test_overlap_queue_defers_until_active_finishes(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    persistence = scheduler.persistence
    release = asyncio.Event()

    @scheduler.task()
    async def blocker2() -> str:
        await release.wait()
        return "done"

    schedule = await scheduler.schedule_interval(blocker2, every=3600, overlap_policy="queue")
    from taskflow._utils import to_utc
    from taskflow.core.invocation import TaskInvocation
    from taskflow.core.states import TaskState

    active = TaskInvocation(
        id="inv-active-q",
        task_name=blocker2.__taskflow_definition__.name,
        status=TaskState.RUNNING,
        created_at=datetime.now(tz=UTC),
        schedule_id=schedule.id,
    )
    await persistence.save_invocation(active)
    record = await scheduler.get_schedule_record(schedule.id)
    original_next_run = to_utc(record.next_run_at)
    await scheduler._engine._fire_schedule(record, datetime.now(tz=UTC))
    # Deferred: the due fire remains due (not advanced past it).
    fresh = await scheduler.get_schedule_record(schedule.id)
    assert fresh.next_run_at is not None
    assert to_utc(fresh.next_run_at) <= original_next_run + timedelta(seconds=1)
    assert scheduler._engine.overlap_deferrals >= 1
    release.set()


@pytest.mark.integration
async def test_overlap_replace_cancels_active_run(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    persistence = scheduler.persistence

    @scheduler.task()
    async def long_task() -> str:
        await asyncio.sleep(30)
        return "nope"

    schedule = await scheduler.schedule_interval(long_task, every=3600, overlap_policy="replace")
    from taskflow.core.states import TaskState

    handle = await scheduler.enqueue(long_task)
    invocation = await persistence.get_invocation(handle.id)
    # Simulate the linkage the engine sets for schedule fires.
    await persistence.save_invocation(invocation.copy_with(schedule_id=schedule.id))

    record = await scheduler.get_schedule_record(schedule.id)
    await scheduler._engine._fire_schedule(record, datetime.now(tz=UTC))
    fresh = await persistence.get_invocation(handle.id)
    assert fresh.status is TaskState.CANCELLED  # replaced


@pytest.mark.integration
async def test_preview_schedule_does_not_dispatch(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def hourly() -> str:
        return "ok"

    schedule = await scheduler.schedule_cron(hourly, cron="0 * * * *")
    preview = await scheduler.preview_schedule(schedule.id, occurrences=3)
    assert len(preview) == 3
    assert all(p.minute == 0 for p in preview)
    assert preview == sorted(preview)
    # Previewing must not create invocations.
    page = await scheduler.list_tasks(task_name=hourly.__taskflow_definition__.name)
    assert page.total == 0


@pytest.mark.integration
async def test_preview_trigger_pure(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    times = await scheduler.preview_trigger({"type": "interval", "every": 600, "fixed_rate": True}, occurrences=4)
    assert len(times) == 4
    deltas = {b - a for a, b in itertools.pairwise(times)}
    assert deltas == {timedelta(seconds=600)}


@pytest.mark.integration
async def test_schedule_lifecycle_disable_enable_clone_expire(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def tick() -> str:
        return "ok"

    schedule = await scheduler.schedule_interval(tick, every=3600)
    await scheduler.disable_schedule(schedule.id)
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.status.value == "disabled"
    await scheduler.enable_schedule(schedule.id)
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.status.value == "active"

    cloned = await scheduler.clone_schedule(schedule.id)
    assert cloned.id != schedule.id
    cloned_record = await scheduler.get_schedule_record(cloned.id)
    assert cloned_record.task_name == record.task_name

    await scheduler.expire_schedule(schedule.id)
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.status.value == "completed"

    next_run = await scheduler.recalculate_schedule(cloned.id)
    assert next_run is not None


@pytest.mark.integration
async def test_manual_interventions_are_audited(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def retry_me() -> str:
        raise RuntimeError("boom")

    handle = await scheduler.enqueue(retry_me)
    await memory_sandbox.wait_for(
        lambda: _is_terminal(scheduler, handle.id), timeout=10
    )
    await scheduler.retry_task(handle.id, actor="alice")
    await scheduler.handle_cancel(handle.id, actor="bob")
    page = await scheduler.list_audit(limit=50)
    actions = {record.action for record in page.items}
    assert "task.retry" in actions
    assert "task.cancel" in actions
    actors = {record.actor for record in page.items}
    assert {"alice", "bob"} <= actors


async def _is_terminal(scheduler, invocation_id: str) -> bool:
    from taskflow.core.states import TaskState

    invocation = await scheduler.persistence.get_invocation(invocation_id)
    return invocation is not None and invocation.status in (
        TaskState.SUCCEEDED,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.TIMED_OUT,
    )


@pytest.mark.integration
async def test_event_triggered_schedule_fires_on_emit(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def react_to_customer() -> str:
        return "reacted"

    from taskflow.scheduler.schedules import ScheduleSpec

    spec = ScheduleSpec(trigger={"type": "event", "event_type": "customer.created"})
    await scheduler._create_schedule_named(react_to_customer, spec)
    # Refresh the engine's event-schedule cache and emit.
    await scheduler._engine._refresh_event_schedules()
    fired = await scheduler._engine.handle_application_event("customer.created")
    assert fired == 1
    assert scheduler._engine.fires_dispatched >= 1


@pytest.mark.integration
async def test_autoscaling_snapshot_and_diagnostics(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def sample() -> str:
        return "ok"

    handle = await scheduler.enqueue(sample)
    await memory_sandbox.wait_for(
        lambda: _status_is(scheduler, handle.id, "succeeded"), timeout=10
    )
    snapshot = await scheduler.autoscaling_snapshot()
    assert snapshot["invocations"]["succeeded"] >= 1
    assert snapshot["active_workers"] >= 1
    report = await scheduler.diagnostics()
    assert report["outbox_unpublished"] == 0
    assert report["stalled_invocations"] == []


@pytest.mark.integration
async def test_queue_backlog_is_reported() -> None:
    from taskflow.scheduler.scheduler import Scheduler

    scheduler = Scheduler(config={"builtin_worker": False, "engine_enabled": False})

    @scheduler.task()
    async def sample() -> str:
        return "ok"

    await scheduler.start()
    try:
        assert (await scheduler.diagnostics())["queue_backlogs"] == {"default": 0}
        for delay in (None, None, None, 60):
            await scheduler.enqueue(sample, delay=delay)
        assert await scheduler.queue.dequeue(queues=("default",), timeout=1, lease_seconds=60)

        # Ready, delayed and in-flight messages, as in QueueBackend.depths().
        assert (await scheduler.diagnostics())["queue_backlogs"] == {"default": 4}
        snapshot = await scheduler.autoscaling_snapshot()
        assert snapshot["queues"]["default"]["depth"] == 4
    finally:
        await scheduler.stop()


async def _status_is(scheduler, invocation_id: str, expected: str) -> bool:

    invocation = await scheduler.persistence.get_invocation(invocation_id)
    return invocation is not None and invocation.status.value == expected
