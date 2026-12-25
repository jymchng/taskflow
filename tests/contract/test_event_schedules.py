"""Contract: event-triggered schedules count their runs and stop at ``max_runs`` (#434)."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from tests.contract.test_schedule_resume import (  # noqa: F401 - fixtures
    Start,
    _record,
    _runs,
    open_store,
    start,
)

from taskflow.core.states import ScheduleStatus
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
