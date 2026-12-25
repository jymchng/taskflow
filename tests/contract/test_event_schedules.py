"""Contract: event-triggered schedules keep to the limits a schedule can have (#434)."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from tests.contract.test_schedule_resume import (  # noqa: F401 - fixtures
    Start,
    _record,
    _runs,
    open_store,
    start,
)

from taskflow import schedule
from taskflow.backends.memory import MemoryCoordination, MemoryPersistence
from taskflow.backends.postgres import PostgresCoordination
from taskflow.backends.redis import RedisCoordination, RedisPersistence
from taskflow.backends.sqlite import SQLiteCoordination, SQLitePersistence
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.exceptions import ConfigurationError
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.scheduler import Scheduler
from taskflow.scheduler.schedules import ScheduleSpec

EVENT = "order.created"


@pytest.fixture
async def schedulers(
    start: Start,  # noqa: F811
    caplog: pytest.LogCaptureFixture,
) -> AsyncIterator[Callable[..., Any]]:
    """Schedulers sharing one event schedule; none may log a failure."""

    async def _create(count: int = 1, **options: Any) -> list[Scheduler]:
        processes = [await start() for _ in range(count)]
        spec = ScheduleSpec(trigger={"type": "event", "event_type": EVENT}, **options)
        await processes[0]._create_schedule("noop", spec)
        for process in processes:
            await process._engine._refresh_event_schedules()
        return processes

    with caplog.at_level(logging.WARNING, logger="taskflow"):
        yield _create
    messages = [record.getMessage() for record in caplog.get_records("call")]
    assert [message for message in messages if "failed" in message] == []


@pytest.fixture
async def coordinations(
    open_store: Callable[[], Any],  # noqa: F811
    tmp_path: Path,
) -> AsyncIterator[Callable[..., Any]]:
    """Coordination on the service under test, one object per process."""
    opened: list[Any] = []

    async def _open(count: int) -> list[Any]:
        store = open_store()
        for _ in range(count):
            if isinstance(store, MemoryPersistence):
                opened.append(opened[0] if opened else MemoryCoordination())
            elif isinstance(store, SQLitePersistence):
                opened.append(SQLiteCoordination(tmp_path / "locks.sqlite3"))
            elif isinstance(store, RedisPersistence):
                opened.append(RedisCoordination(client=store.client, prefix=store._prefix))
            else:
                opened.append(PostgresCoordination(store._dsn, pool_size=4))
                await opened[-1].connect()
        return opened

    yield _open
    for coordination in opened:
        if isinstance(coordination, (SQLiteCoordination, PostgresCoordination)):
            await coordination.close()


async def test_max_runs_completes_the_schedule(schedulers: Callable[..., Any]) -> None:
    [scheduler] = await schedulers(max_runs=2)

    await scheduler.emit_event(EVENT, {})
    first = await _record(scheduler)
    assert (first.run_count, first.status) == (1, ScheduleStatus.ACTIVE)
    assert first.last_run_at is not None

    for _ in range(4):
        await scheduler.emit_event(EVENT, {})
    record = await _record(scheduler)
    assert await _runs(scheduler) == 2
    assert (record.run_count, record.status) == (2, ScheduleStatus.COMPLETED)
    assert record.last_run_at >= first.last_run_at
    assert record.next_run_at is None


@pytest.mark.parametrize(
    ("max_runs", "runs", "status"),
    [(3, 3, ScheduleStatus.COMPLETED), (None, 12, ScheduleStatus.ACTIVE)],
)
async def test_simultaneous_events_on_several_schedulers(
    schedulers: Callable[..., Any], max_runs: int | None, runs: int, status: ScheduleStatus
) -> None:
    processes = await schedulers(count=2, max_runs=max_runs)

    await asyncio.gather(*(p.emit_event(EVENT, {}) for p in processes for _ in range(6)))

    record = await _record(processes[0])
    assert await _runs(processes[0]) == runs
    assert (record.run_count, record.status) == (runs, status)


async def test_a_paused_schedule_does_not_fire(
    schedulers: Callable[..., Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    [scheduler] = await schedulers()
    store = scheduler.persistence
    read = store.get_schedule

    async def paused_after_the_read(schedule_id: str) -> Any:
        record = dataclasses.replace(await read(schedule_id))
        await store.update_schedule_status(schedule_id, ScheduleStatus.PAUSED)
        return record

    monkeypatch.setattr(store, "get_schedule", paused_after_the_read)
    await scheduler.emit_event(EVENT, {})
    monkeypatch.undo()
    record = await _record(scheduler)
    assert await _runs(scheduler) == 0
    assert (record.run_count, record.status) == (0, ScheduleStatus.PAUSED)

    await scheduler.resume_schedule(record.id)
    await scheduler.emit_event(EVENT, {})
    assert await _runs(scheduler) == 1
    assert (await _record(scheduler)).run_count == 1


async def test_a_schedule_resumed_at_its_limit_completes_again(
    schedulers: Callable[..., Any],
) -> None:
    [scheduler] = await schedulers(max_runs=1)
    await scheduler.emit_event(EVENT, {})
    record = await _record(scheduler)
    await scheduler.persistence.update_schedule_status(record.id, ScheduleStatus.ACTIVE)

    await scheduler.emit_event(EVENT, {})

    settled = await _record(scheduler)
    assert await _runs(scheduler) == 1
    assert (settled.run_count, settled.status) == (1, ScheduleStatus.COMPLETED)
    assert settled.last_run_at == record.last_run_at


async def test_event_schedules_are_found_among_many_others(
    schedulers: Callable[..., Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("taskflow.scheduler.engine._DUE_INDEX_PAGE", 5)
    [scheduler] = await schedulers()
    record = await _record(scheduler)
    later = datetime.now(UTC) + timedelta(days=1)
    for number in range(5):  # timed schedules are listed first
        timed = dataclasses.replace(
            record,
            id=f"timed-{number}",
            trigger={"type": "interval", "every": 3600.0},
            next_run_at=later,
        )
        await scheduler.persistence.save_schedule(timed)
    await scheduler._engine._refresh_event_schedules()

    await scheduler.emit_event(EVENT, {})

    assert await _runs(scheduler) == 1

    # More of them than one page holds.
    for number in range(12):
        await scheduler.persistence.save_schedule(
            dataclasses.replace(record, id=f"event-{number}", run_count=0)
        )
    await scheduler._engine._refresh_event_schedules()
    assert len(scheduler._engine._event_schedules) == 13


async def test_events_before_start_at_and_after_end_at_do_not_fire(
    schedulers: Callable[..., Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    start_at, end_at = now + timedelta(hours=1), now + timedelta(hours=2)
    [scheduler] = await schedulers(start_at=start_at, end_at=end_at)
    second = timedelta(seconds=1)
    seen = []
    for moment in (start_at - second, start_at, end_at, end_at + second):

        async def clock(moment: datetime = moment) -> datetime:
            return moment

        monkeypatch.setattr(scheduler._engine, "_now", clock)
        await scheduler.emit_event(EVENT, {})
        record = await _record(scheduler)
        seen.append((record.run_count, record.status))

    active, completed = ScheduleStatus.ACTIVE, ScheduleStatus.COMPLETED
    assert seen == [(0, active), (1, active), (2, active), (2, completed)]
    assert await _runs(scheduler) == 2


async def _statuses(scheduler: Scheduler) -> list[TaskState]:
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)
    return sorted((run.status for run in page.items), key=lambda status: status.value)


@pytest.mark.parametrize("policy", ["forbid", "coalesce"])
async def test_no_second_run_while_one_is_active(
    schedulers: Callable[..., Any], policy: str
) -> None:
    [scheduler] = await schedulers(overlap_policy=policy)
    await scheduler.emit_event(EVENT, {})
    await scheduler.emit_event(EVENT, {})
    assert await _runs(scheduler) == 1
    assert (await _record(scheduler)).run_count == 1  # a skipped event is not a run
    assert scheduler._engine.skipped_by_reason[f"overlap:{policy}"] == 1

    [run] = (await scheduler.persistence.list_invocations(InvocationFilter(), limit=2)).items
    await scheduler.handle_cancel(run.id)
    await scheduler.emit_event(EVENT, {})
    assert await _runs(scheduler) == 2


async def test_replace_cancels_the_active_run(schedulers: Callable[..., Any]) -> None:
    [scheduler] = await schedulers(overlap_policy="replace")
    await scheduler.emit_event(EVENT, {})
    await scheduler.emit_event(EVENT, {})
    assert await _statuses(scheduler) == [TaskState.CANCELLED, TaskState.QUEUED]
    assert (await _record(scheduler)).run_count == 2


@pytest.mark.parametrize("policy", ["forbid", "replace"])
async def test_simultaneous_events_leave_one_active_run(
    schedulers: Callable[..., Any], coordinations: Callable[..., Any], policy: str
) -> None:
    processes = await schedulers(count=2, overlap_policy=policy)
    for process, coordination in zip(processes, await coordinations(2), strict=True):
        process._coordinator._coordination = coordination

    await asyncio.gather(*(p.emit_event(EVENT, {}) for p in processes for _ in range(4)))

    statuses = await _statuses(processes[0])
    assert statuses.count(TaskState.QUEUED) == 1
    assert len(statuses) == (1 if policy == "forbid" else 8)


@pytest.mark.parametrize("declare", [ScheduleSpec, None])
def test_queueing_events_is_refused(declare: Any) -> None:
    """The ``queue`` policy keeps a fire due, and an event has no due time."""
    with pytest.raises(ConfigurationError, match="queue"):
        if declare is None:
            schedule(on_event=EVENT, overlap_policy="queue")
        else:
            declare(trigger={"type": "event", "event_type": EVENT}, overlap_policy="queue")


async def test_a_new_lock_has_one_owner(coordinations: Callable[..., Any]) -> None:
    now = datetime.now(UTC)
    first, second = await coordinations(2)
    for attempt in range(10):
        tokens = await asyncio.gather(
            *(
                c.acquire_lock(f"lock-{attempt}", owner=f"owner-{n}", ttl=60.0, now=now)
                for n, c in enumerate([first, second, first, second])
            )
        )
        assert len([token for token in tokens if token is not None]) == 1
