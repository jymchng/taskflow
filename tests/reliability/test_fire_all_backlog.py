"""``fire_all`` catch-up: the whole backlog, once, within every limit."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow._utils import to_utc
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

CAP = 50
_db_time: list[datetime] = []  # the time SQLite claims see, set by _tick


@task(name="fire_all.noop")
async def noop() -> None: ...


@pytest.fixture
async def pair(tmp_path: Any, monkeypatch: Any) -> AsyncIterator[tuple[Scheduler, Scheduler]]:
    """Two schedulers on one store; their engines only move when ticked."""
    _db_time.clear()
    real_now = sqlite_backend._db_now
    monkeypatch.setattr(
        sqlite_backend,
        "_db_now",
        lambda conn: _db_time[-1].timestamp() if _db_time else real_now(conn),
    )
    path = tmp_path / "backlog.sqlite3"
    schedulers = []
    for _ in range(2):
        scheduler = Scheduler(
            config=fast_config(
                builtin_worker=False,
                tick_interval=3600.0,
                misfire_grace_seconds=60.0,
                misfire_catchup_limit=CAP,
            ),
            clock=FakeClock(),
            queue=SQLiteQueue(path),
            persistence=SQLitePersistence(path),
            results=SQLiteResultStore(path),
            coordination=SQLiteCoordination(path),
        )
        scheduler.register(noop)
        await scheduler.start()
        engine: Any = scheduler._engine
        engine._stop.set()
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
        schedulers.append(scheduler)
    yield schedulers[0], schedulers[1]
    for scheduler in schedulers:
        await scheduler.stop(grace=1.0)


async def _every_10s(scheduler: Scheduler, **options: Any) -> tuple[str, datetime]:
    options = {"misfire_policy": "fire_all", **options}
    schedule = await scheduler.schedule_interval(noop, every=10.0, **options)
    assert schedule.next_run_at is not None
    return schedule.id, to_utc(schedule.next_run_at)


async def _tick(schedulers: tuple[Scheduler, ...], now: datetime) -> None:
    _db_time[:] = [now]

    async def one(scheduler: Scheduler) -> None:
        engine: Any = scheduler._engine
        engine._due_next_claim = 0.0
        await engine.tick_once(now)

    await asyncio.gather(*(one(scheduler) for scheduler in schedulers))


async def _fired(scheduler: Scheduler, first: datetime) -> list[int]:
    """Fires as offsets from *first* in intervals of 10 s; repeats would show."""
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    offsets = [(to_utc(i.scheduled_fire_time) - first).total_seconds() / 10 for i in page.items]
    assert all(abs(offset - round(offset)) < 1e-3 for offset in offsets)
    return sorted(round(offset) for offset in offsets)


@pytest.mark.parametrize("ran_before", [True, False], ids=["running", "first-evaluation"])
async def test_backlog_is_dispatched_once_by_two_schedulers(pair, ran_before) -> None:
    schedule_id, first = await _every_10s(pair[0])
    if ran_before:
        await _tick(pair, first)
        assert await _fired(pair[0], first) == [0]
    # Down for 300 s; the latest missed fire is within the grace window.
    now = first + timedelta(seconds=301)
    for _ in range(3):
        await _tick(pair, now)
    assert await _fired(pair[0], first) == list(range(31))
    record = await pair[0].get_schedule_record(schedule_id)
    assert record is not None and record.run_count == 31

    await _tick(pair, now + timedelta(seconds=9))
    assert await _fired(pair[0], first) == list(range(32))


async def test_fires_beyond_the_cap_are_dropped_and_counted(pair) -> None:
    _, first = await _every_10s(pair[0])
    now = first + timedelta(seconds=2000)  # 201 fires
    await _tick(pair[:1], now)
    await _tick(pair, now + timedelta(seconds=1))
    assert await _fired(pair[0], first) == list(range(201 - CAP, 201))  # the latest
    engine: Any = pair[0]._engine
    assert engine.snapshot()["skipped_by_reason"] == {"misfire:fire_all": 201 - CAP}


@pytest.mark.parametrize("ran_before", [True, False])
@pytest.mark.parametrize("down", [300, 2000])
async def test_max_runs_is_never_exceeded(pair, ran_before, down) -> None:
    schedule_id, first = await _every_10s(pair[0], max_runs=3)
    if ran_before:
        await _tick(pair, first)
    last = down // 10
    for extra in (0, 10, 20):
        await _tick(pair, first + timedelta(seconds=down + extra))
    expected = [0, last - 1, last] if ran_before else [last - 2, last - 1, last]
    assert await _fired(pair[0], first) == expected
    record = await pair[0].get_schedule_record(schedule_id)
    assert record is not None
    assert (record.run_count, record.status) == (3, ScheduleStatus.COMPLETED)


@pytest.mark.parametrize("policy", ["skip", "fire_once", "fire_latest", "fire_all"])
async def test_max_runs_lowered_below_the_run_count_fires_nothing(pair, policy) -> None:
    schedule_id, first = await _every_10s(pair[0], misfire_policy=policy)
    for n in range(2):
        await _tick(pair, first + timedelta(seconds=10 * n))
    record = await pair[0].get_schedule_record(schedule_id)
    assert record is not None and record.run_count == 2
    record.max_runs = 2
    await pair[0].persistence.save_schedule(record)
    await _tick(pair, first + timedelta(seconds=20))
    assert await _fired(pair[0], first) == [0, 1]
    record = await pair[0].get_schedule_record(schedule_id)
    assert record is not None and record.status is ScheduleStatus.COMPLETED


async def test_backlog_stops_at_end_at(pair) -> None:
    # Ends after 6 fires; the cap must not be spent on fires that never existed.
    end_at = datetime.now(UTC) + timedelta(seconds=65)
    schedule_id, first = await _every_10s(pair[0], end_at=end_at)
    await _tick(pair, first + timedelta(seconds=2000))
    assert await _fired(pair[0], first) == list(range(6))
    record = await pair[0].get_schedule_record(schedule_id)
    assert record is not None and record.status is ScheduleStatus.COMPLETED


async def test_time_spent_paused_is_not_a_backlog(pair) -> None:
    schedule_id, first = await _every_10s(pair[0])
    await _tick(pair, first)
    # Resuming recomputes the next run from "now"; nothing before it is owed.
    record = await pair[0].get_schedule_record(schedule_id)
    assert record is not None
    record.next_run_at = first + timedelta(seconds=300)
    await pair[0].persistence.save_schedule(record)
    await _tick(pair, first + timedelta(seconds=301))
    assert await _fired(pair[0], first) == [0, 30]


async def test_failed_dispatch_resumes_where_it_stopped(pair, monkeypatch) -> None:
    _, first = await _every_10s(pair[0])
    engine: Any = pair[0]._engine
    submit, calls = engine._submit, 0

    async def flaky(*args: Any) -> None:
        nonlocal calls
        calls += 1
        if calls == 4:
            raise ConnectionError("store unavailable")
        await submit(*args)

    monkeypatch.setattr(engine, "_submit", flaky)
    now = first + timedelta(seconds=90)
    await _tick(pair[:1], now)
    assert await _fired(pair[0], first) == [0, 1, 2]
    await _tick(pair, now + timedelta(seconds=1))  # not after the claim lease
    assert await _fired(pair[0], first) == list(range(10))


async def test_jittered_backlog_has_one_fire_per_slot(pair) -> None:
    from taskflow.scheduler.schedules import ScheduleSpec

    trigger = {"type": "interval", "every": 10.0, "jitter": 10.0}
    schedule = await pair[0]._create_schedule_named(
        noop, ScheduleSpec(trigger=trigger, misfire_policy="fire_all")
    )
    record = await pair[0].get_schedule_record(schedule.id)
    assert record is not None and record.created_at is not None
    start = to_utc(record.created_at)
    for seconds in (125, 260, 400):
        await _tick(pair, start + timedelta(seconds=seconds))
    page = await pair[0].persistence.list_invocations(InvocationFilter(), limit=1000)
    slots = [(to_utc(i.scheduled_fire_time) - start).total_seconds() // 10 for i in page.items]
    assert len(slots) == len(set(slots))
    assert set(range(2, 39)) <= {int(slot) for slot in slots}


async def test_fixed_delay_backlog_is_dispatched_once(pair) -> None:
    _, first = await _every_10s(pair[0], fixed_rate=False)
    await _tick(pair, first + timedelta(seconds=301))
    await _tick(pair, first + timedelta(seconds=302))
    assert await _fired(pair[0], first) == list(range(31))
