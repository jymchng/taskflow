"""Contract: resuming or editing a schedule loses no run and no other change (#387).

Schedules are due far from now and engines only move when ticked, so no result
depends on how fast a test runs.
"""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)
from tests.fixtures.helpers import fast_config

from taskflow import schedule, task
from taskflow.core.states import ScheduleStatus
from taskflow.persistence.models import ScheduleRecord
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.scheduler import Scheduler

SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
#: Stores keep epoch floats, which do not preserve every microsecond.
CLOSE = timedelta(milliseconds=1)

Start = Callable[..., Awaitable[Scheduler]]


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def open_store(request: Any, tmp_path: Any) -> AsyncIterator[Callable[[], Any]]:
    if request.param == "memory":
        from taskflow.backends.memory import MemoryPersistence

        shared = MemoryPersistence()
        yield lambda: shared
    elif request.param == "sqlite":
        from taskflow.backends.sqlite import SQLitePersistence

        yield lambda: SQLitePersistence(tmp_path / "resume.sqlite3")
    elif request.param == "redis":
        from taskflow.backends.redis import RedisPersistence

        client = fake_redis_client()
        yield lambda: RedisPersistence(client=client)
    elif request.param == "redis-live":
        from taskflow.backends.redis import RedisPersistence

        async with live_redis_client() as (client, prefix):
            yield lambda: RedisPersistence(client=client, prefix=prefix)
    else:
        from taskflow.backends.postgres import PostgresPersistence

        dsn = require_postgres()
        await reset_postgres(dsn)
        yield lambda: PostgresPersistence(dsn, pool_size=2)


async def _noop() -> None: ...


@pytest.fixture
async def start(open_store: Callable[[], Any]) -> AsyncIterator[Start]:
    """Start scheduler processes on one store, their engines parked."""
    started: list[Scheduler] = []

    async def _start(*functions: Any) -> Scheduler:
        config = fast_config(builtin_worker=False, tick_interval=3600.0, misfire_grace_seconds=60.0)
        scheduler = Scheduler(config=config, persistence=open_store())
        scheduler.register(_noop, name="noop")
        for function in functions:
            scheduler.register(function)
        started.append(scheduler)
        await scheduler.start()
        engine = scheduler._engine
        engine._stop.set()
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=10)
        return scheduler

    yield _start
    for scheduler in started:
        await scheduler.stop(grace=1)


async def _record(scheduler: Scheduler) -> ScheduleRecord:
    [record] = (await scheduler.list_schedules()).items
    return dataclasses.replace(record)


async def _change(scheduler: Scheduler, **changes: Any) -> ScheduleRecord:
    """Change the stored record as if time or an engine had done it."""
    record = dataclasses.replace(await _record(scheduler), **changes)
    await scheduler.persistence.save_schedule(record)
    scheduler._note_schedule_saved(record)
    return await _record(scheduler)


async def _tick(scheduler: Scheduler) -> int:
    engine = scheduler._engine
    before = engine.fires_dispatched
    engine._due_next_claim = 0.0
    await engine.tick_once(datetime.now(UTC))
    return engine.fires_dispatched - before


async def _runs(scheduler: Scheduler) -> int:
    return (await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)).total


def _daily(moment: datetime) -> str:
    return f"{moment.minute} {moment.hour} * * *"


def _soon() -> datetime:
    return datetime.now(UTC) + 2 * HOUR


TRIGGERS: dict[str, Callable[[], dict[str, Any]]] = {
    "cron": lambda: {"type": "cron", "expression": _daily(_soon())},
    "interval": lambda: {"type": "interval", "every": 86400.0},
    "jitter": lambda: {"type": "interval", "every": 86400.0, "jitter": 3600.0},
    "fixed_delay": lambda: {"type": "interval", "every": 86400.0, "fixed_rate": False},
    "composite": lambda: {
        "type": "composite",
        "operator": "or",
        "triggers": [
            {"type": "cron", "expression": _daily(_soon())},
            {"type": "interval", "every": 7 * 86400.0},
        ],
        "exclude": [],
    },
    "once": lambda: {"type": "once", "run_at": _soon().isoformat()},
}


async def _create(scheduler: Scheduler, trigger: dict[str, Any], **options: Any) -> ScheduleRecord:
    from taskflow.scheduler.schedules import ScheduleSpec

    if trigger["type"] == "once":
        await scheduler.schedule_once("noop", run_at=datetime.fromisoformat(trigger["run_at"]))
    else:
        await scheduler._create_schedule("noop", ScheduleSpec(trigger=trigger, **options))
    return await _record(scheduler)


@pytest.mark.parametrize("kind", TRIGGERS)
async def test_resume_keeps_the_next_run(start: Start, kind: str) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS[kind]())
    for _ in range(3):
        await scheduler.pause_schedule(created.id)
        await scheduler.resume_schedule(created.id)
        resumed = await _record(scheduler)
        assert resumed.status is ScheduleStatus.ACTIVE
        assert resumed.next_run_at == created.next_run_at


async def test_resume_keeps_a_first_run_before_start_at_is_reached(start: Start) -> None:
    scheduler = await start()
    begin = datetime.now(UTC) + 3 * DAY
    trigger = {"type": "cron", "expression": _daily(begin + HOUR)}
    created = await _create(scheduler, trigger, start_at=begin)
    assert begin < created.next_run_at < begin + HOUR + MINUTE
    await scheduler.pause_schedule(created.id)
    await scheduler.resume_schedule(created.id)
    assert (await _record(scheduler)).next_run_at == created.next_run_at


@pytest.mark.parametrize("policy", ["skip", "fire_once", "fire_latest", "fire_all"])
@pytest.mark.parametrize("kind", ["cron", "interval", "composite"])
async def test_runs_missed_while_paused_are_skipped(start: Start, kind: str, policy: str) -> None:
    """As documented: resume continues from now, whatever the misfire policy."""
    scheduler = await start()
    now = datetime.now(UTC)
    created = await _create(scheduler, TRIGGERS[kind](), misfire_policy=policy)
    await scheduler.pause_schedule(created.id)
    await _change(scheduler, created_at=now - 10 * DAY - HOUR, next_run_at=now - 5 * DAY)
    await scheduler.resume_schedule(created.id)
    resumed = await _record(scheduler)
    assert now < resumed.next_run_at <= now + DAY + MINUTE
    assert await _tick(scheduler) == 0


async def test_one_off_that_came_due_while_paused_runs_once(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["once"]())
    await scheduler.pause_schedule(created.id)
    past = datetime.now(UTC) - HOUR
    await _change(scheduler, trigger={"type": "once", "run_at": past.isoformat()}, next_run_at=past)
    assert await _tick(scheduler) == 0
    await scheduler.resume_schedule(created.id)
    assert await _tick(scheduler) == 1
    assert await _tick(scheduler) == 0
    assert (await _record(scheduler)).status is ScheduleStatus.COMPLETED


@pytest.mark.parametrize("kind", ["cron", "interval"])
async def test_schedule_that_ended_while_paused_does_not_run(start: Start, kind: str) -> None:
    scheduler = await start()
    now = datetime.now(UTC)
    created = await _create(scheduler, TRIGGERS[kind](), end_at=now + 4 * DAY)
    await scheduler.pause_schedule(created.id)
    await _change(scheduler, next_run_at=now - 2 * HOUR, end_at=now - HOUR)
    await scheduler.resume_schedule(created.id)
    ended = await _record(scheduler)
    assert ended.status is ScheduleStatus.COMPLETED
    assert ended.next_run_at > ended.end_at
    audit = await scheduler.list_audit(action="schedule.resume")
    assert [entry.details for entry in audit.items] == [{"status": "completed"}]


async def test_resume_with_used_up_max_runs_does_not_run(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["interval"](), max_runs=2)
    await scheduler.pause_schedule(created.id)
    await _change(scheduler, run_count=2, next_run_at=datetime.now(UTC) - HOUR)
    await scheduler.resume_schedule(created.id)
    await _change(scheduler, next_run_at=datetime.now(UTC) - SECOND)
    assert await _tick(scheduler) == 0
    assert (await _record(scheduler)).status is ScheduleStatus.COMPLETED


# -- edits ----------------------------------------------------------------------------


async def test_edit_that_leaves_the_timing_alone_keeps_the_next_run(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["cron"]())
    await scheduler.pause_schedule(created.id)
    await scheduler.reschedule_schedule(created.id, queue="other", max_runs=5)
    await scheduler.reschedule_schedule(created.id, trigger=dict(created.trigger))
    edited = await _record(scheduler)
    assert (edited.queue, edited.max_runs) == ("other", 5)
    assert edited.next_run_at == created.next_run_at


@pytest.mark.parametrize("paused", [True, False], ids=["paused", "active"])
async def test_new_trigger_starts_from_now(start: Start, paused: bool) -> None:
    """Not from the next run of the old trigger, which may be weeks away."""
    scheduler = await start()
    created = await _create(scheduler, {"type": "interval", "every": 30 * 86400.0})
    if paused:
        await scheduler.pause_schedule(created.id)
    hourly = {"type": "interval", "every": 3600.0}
    await scheduler.reschedule_schedule(created.id, trigger=hourly)
    if paused:
        await scheduler.pause_schedule(created.id)
        await scheduler.resume_schedule(created.id)
    edited = await _record(scheduler)
    assert abs(edited.next_run_at - (created.created_at + HOUR)) < CLOSE


async def test_new_start_at_applies(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["cron"]())
    begin = created.next_run_at + 3 * DAY - HOUR
    await scheduler.reschedule_schedule(created.id, start_at=begin)
    assert (await _record(scheduler)).next_run_at == created.next_run_at + 3 * DAY


async def test_edit_does_not_drop_a_due_run(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["interval"]())
    await _change(scheduler, next_run_at=datetime.now(UTC) - SECOND)
    await scheduler.reschedule_schedule(created.id, queue="other")
    assert await _tick(scheduler) == 1


async def test_invalid_edit_changes_nothing(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["cron"]())
    trigger = {"type": "cron", "expression": "not a cron"}
    with pytest.raises(ValueError):
        await scheduler.reschedule_schedule(created.id, queue="other", trigger=trigger)
    assert await _record(scheduler) == created


async def test_recalculate_waits_for_start_at(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["cron"]())
    begin = created.next_run_at + 3 * DAY - HOUR
    await scheduler.reschedule_schedule(created.id, start_at=begin)
    expected = created.next_run_at + 3 * DAY
    assert await scheduler.recalculate_schedule(created.id) == expected
    assert (await _record(scheduler)).next_run_at == expected


async def test_recalculate_replaces_a_run_moved_too_far(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["cron"]())
    await _change(scheduler, next_run_at=created.next_run_at + 5 * DAY)
    assert await scheduler.recalculate_schedule(created.id) == created.next_run_at


async def test_declaration_changed_while_paused(start: Start) -> None:
    def declared(**options: Any) -> Any:
        @schedule(**options)
        @task(name="reports.build")
        async def build() -> None: ...

        return build

    first = await start(declared(every=30 * 86400.0))
    created = await _record(first)
    await first.pause_schedule(created.id)
    second = await start(declared(every=3600.0))
    await second.resume_schedule(created.id)
    resumed = await _record(second)
    assert abs(resumed.next_run_at - (created.created_at + HOUR)) < CLOSE


# -- concurrent changes ---------------------------------------------------------------


async def _while_changing(
    scheduler: Scheduler,
    monkeypatch: pytest.MonkeyPatch,
    meanwhile: Callable[[], Awaitable[Any]],
    change: Callable[[], Awaitable[Any]],
) -> None:
    """Run *change*, with *meanwhile* running after it read the record."""
    persistence = scheduler.persistence
    now, pending = persistence.now, [meanwhile]

    async def interrupted() -> datetime:
        if pending:
            await pending.pop()()
        return await now()

    with monkeypatch.context() as patch:
        patch.setattr(persistence, "now", interrupted)
        await change()
    assert not pending


async def test_resume_does_not_undo_a_concurrent_edit(
    start: Start, monkeypatch: pytest.MonkeyPatch
) -> None:
    scheduler, other = await start(), await start()
    created = await _create(scheduler, TRIGGERS["cron"]())
    await scheduler.pause_schedule(created.id)

    async def edit() -> None:
        record = dataclasses.replace(await _record(other), queue="edited")
        await other.persistence.save_schedule(record)

    await _while_changing(
        scheduler, monkeypatch, edit, lambda: scheduler.resume_schedule(created.id)
    )
    resumed = await _record(scheduler)
    assert (resumed.queue, resumed.status) == ("edited", ScheduleStatus.ACTIVE)


async def test_late_second_resume_does_not_repeat_a_run(
    start: Start, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another resume wins, and its schedule fires before this one saves."""
    scheduler, other = await start(), await start()
    created = await _create(scheduler, TRIGGERS["interval"]())
    await scheduler.pause_schedule(created.id)

    async def resume_and_fire() -> None:
        await other.resume_schedule(created.id)
        await _change(other, next_run_at=datetime.now(UTC) - SECOND)
        assert await _tick(other) == 1

    await _while_changing(
        scheduler, monkeypatch, resume_and_fire, lambda: scheduler.resume_schedule(created.id)
    )
    resumed = await _record(scheduler)
    assert resumed.run_count == 1
    assert resumed.last_run_at is not None
    assert await _tick(scheduler) == 0
    assert await _runs(scheduler) == 1


async def test_resuming_an_active_schedule_does_not_drop_a_due_run(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["interval"]())
    await _change(scheduler, next_run_at=datetime.now(UTC) - SECOND)
    await scheduler.resume_schedule(created.id)
    assert await _tick(scheduler) == 1


@pytest.mark.parametrize("change", ["reschedule", "recalculate"])
async def test_edit_does_not_undo_a_concurrent_edit(
    start: Start, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    scheduler, other = await start(), await start()
    created = await _create(scheduler, TRIGGERS["cron"]())

    async def edit() -> None:
        record = dataclasses.replace(await _record(other), queue="edited", max_runs=7)
        await other.persistence.save_schedule(record)

    async def apply() -> None:
        if change == "reschedule":
            await scheduler.reschedule_schedule(created.id, max_runs=5)
        else:
            await scheduler.recalculate_schedule(created.id)

    await _while_changing(scheduler, monkeypatch, edit, apply)
    edited = await _record(scheduler)
    assert (edited.queue, edited.max_runs) == ("edited", 5 if change == "reschedule" else 7)


async def test_edit_does_not_repeat_a_run(start: Start, monkeypatch: pytest.MonkeyPatch) -> None:
    """The schedule fires after the edit read it as due."""
    scheduler, other = await start(), await start()
    created = await _create(scheduler, TRIGGERS["interval"]())
    await _change(scheduler, next_run_at=datetime.now(UTC) - SECOND)

    async def fire() -> None:
        assert await _tick(other) == 1

    await _while_changing(
        scheduler,
        monkeypatch,
        fire,
        lambda: scheduler.reschedule_schedule(created.id, queue="other"),
    )
    edited = await _record(scheduler)
    assert (edited.queue, edited.run_count) == ("other", 1)
    assert await _tick(scheduler) == 0
    assert await _runs(scheduler) == 1


async def test_edit_while_the_schedule_fires(start: Start) -> None:
    scheduler = await start()
    created = await _create(scheduler, TRIGGERS["interval"]())
    await _change(scheduler, next_run_at=datetime.now(UTC) - SECOND)
    engine = scheduler._engine
    submit = engine._submit

    async def edit_and_submit(*args: Any) -> None:
        await scheduler.reschedule_schedule(created.id, queue="other")
        await submit(*args)

    engine._submit = edit_and_submit
    assert await _tick(scheduler) == 1
    engine._submit = submit
    assert await _tick(scheduler) == 0
    edited = await _record(scheduler)
    assert (edited.queue, edited.run_count) == ("other", 1)
    assert edited.next_run_at > datetime.now(UTC)
