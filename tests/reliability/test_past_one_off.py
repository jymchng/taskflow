"""A one-off run is owed until it fires, however late it was stored (#312).

``persistence.now`` is moved by hand to place ``run_at`` in the past or to let
it pass while the run is being saved, and engines only move when ticked.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from tests.contract.services import (
    fake_redis_client,
    require_postgres,
    require_redis,
    reset_postgres,
)
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler
from taskflow._utils import new_id
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.persistence.protocols import InvocationFilter

GRACE = 60.0
SECOND = timedelta(seconds=1)
HOUR = timedelta(hours=1)

Build = Callable[[], Awaitable[Scheduler]]


async def _noop() -> str:
    return "ran"


def _stores(backend: str, tmp_path: Path, shared: dict[str, Any]) -> dict[str, Any]:
    """Backends of one scheduler process; every call shares the same store."""
    if backend == "memory":
        from taskflow.backends.memory import MemoryPersistence, MemoryQueue

        if not shared:
            shared.update(queue=MemoryQueue(), persistence=MemoryPersistence())
        return dict(shared)
    if backend == "sqlite":
        path = tmp_path / "one_off.sqlite3"
        return {
            "queue": SQLiteQueue(path),
            "persistence": SQLitePersistence(path),
            "results": SQLiteResultStore(path),
            "coordination": SQLiteCoordination(path),
        }
    if backend.startswith("redis"):
        from taskflow.backends.redis import RedisPersistence, RedisQueue

        if backend == "redis":
            client = shared.setdefault("client", fake_redis_client())
            return {
                "queue": RedisQueue(client=client),
                "persistence": RedisPersistence(client=client),
            }
        url, prefix = require_redis(), shared.setdefault("prefix", new_id("one-off"))
        return {
            "queue": RedisQueue(url, prefix=prefix),
            "persistence": RedisPersistence(url, prefix=prefix),
        }
    from taskflow.backends.postgres import PostgresPersistence, PostgresQueue

    dsn = require_postgres()
    return {
        "queue": PostgresQueue(dsn, pool_size=2),
        "persistence": PostgresPersistence(dsn, pool_size=2),
    }


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def build(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[Build]:
    """Start scheduler processes on one store, their engines parked."""
    if request.param == "postgres":
        await reset_postgres(require_postgres())
    shared: dict[str, Any] = {}
    started: list[Scheduler] = []

    async def _build() -> Scheduler:
        scheduler = Scheduler(
            config=fast_config(
                builtin_worker=False, tick_interval=3600.0, misfire_grace_seconds=GRACE
            ),
            **_stores(request.param, tmp_path, shared),
        )
        scheduler.register(_noop, name="noop")
        await scheduler.start()
        started.append(scheduler)
        engine = scheduler._engine
        engine._stop.set()
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=10)
        return scheduler

    yield _build
    for scheduler in started:
        await scheduler.stop(grace=1)


async def _tick(scheduler: Scheduler) -> int:
    engine = scheduler._engine
    before = engine.fires_dispatched
    engine._due_next_claim = 0.0
    await engine.tick_once(datetime.now(UTC))
    return engine.fires_dispatched - before


async def _the_schedule(scheduler: Scheduler) -> Any:
    [record] = (await scheduler.list_schedules()).items
    return record


async def _runs(scheduler: Scheduler) -> list[tuple[str, TaskState]]:
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)
    return [(run.id, run.status) for run in page.items]


async def _assert_ran_once(scheduler: Scheduler, run_id: str) -> None:
    assert await _tick(scheduler) == 0
    assert await _runs(scheduler) == [(run_id, TaskState.QUEUED)]
    assert (await scheduler.queue.stats("default")).ready == 1
    assert (await _the_schedule(scheduler)).status is ScheduleStatus.COMPLETED


@pytest.mark.parametrize(
    ("late", "policy"),
    [
        (SECOND, "skip"),  # within the grace window, so not a misfire
        (HOUR, "fire_latest"),
        (HOUR, "fire_all"),
        (timedelta(days=3650), "fire_once"),
    ],
)
async def test_past_run_at_runs_at_once(build: Build, late: timedelta, policy: str) -> None:
    scheduler = await build()
    run_at = datetime.now(UTC) - late
    handle = await scheduler.schedule_once("noop", run_at=run_at, misfire_policy=policy)
    assert await _tick(scheduler) == 1
    await _assert_ran_once(scheduler, handle.id)


async def test_run_at_the_epoch_runs_at_once(build: Build) -> None:
    scheduler = await build()
    handle = await scheduler.enqueue_at("noop", at=datetime.fromtimestamp(0, UTC))
    assert await _tick(scheduler) == 1
    await _assert_ran_once(scheduler, handle.id)


async def test_skip_still_drops_a_run_past_the_grace_window(build: Build) -> None:
    scheduler = await build()
    run_at = datetime.now(UTC) - HOUR
    handle = await scheduler.schedule_once("noop", run_at=run_at, misfire_policy="skip")
    assert await _tick(scheduler) == 0
    assert await _runs(scheduler) == [(handle.id, TaskState.CANCELLED)]


async def test_run_at_that_passes_while_saving_is_not_lost(
    build: Build, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The clock passes ``run_at`` between saving the run and its schedule.

    It starts behind the real one, because SQLite and PostgreSQL claim by the
    clock of the database.
    """
    scheduler = await build()
    persistence = scheduler.persistence
    save, clock = persistence.save_invocation, persistence.now
    run_at = datetime.now(UTC) - 2 * SECOND

    async def early() -> datetime:
        return run_at - SECOND

    async def slow_save(*args: Any, **kwargs: Any) -> None:
        await save(*args, **kwargs)

        async def later() -> datetime:
            return run_at + SECOND

        monkeypatch.setattr(persistence, "now", later)

    monkeypatch.setattr(persistence, "now", early)
    monkeypatch.setattr(persistence, "save_invocation", slow_save)
    handle = await scheduler.schedule_once("noop", run_at=run_at)
    monkeypatch.setattr(persistence, "save_invocation", save)
    monkeypatch.setattr(persistence, "now", clock)

    assert await _tick(scheduler) == 1
    await _assert_ran_once(scheduler, handle.id)


async def test_several_schedulers_run_it_once(build: Build) -> None:
    first, second, third = [await build() for _ in range(3)]
    handle = await first.schedule_once("noop", run_at=datetime.now(UTC) - HOUR)
    fired = await asyncio.gather(*(_tick(s) for s in (first, second, third) * 3))
    assert sum(fired) >= 1  # the counters are shared between a scheduler's ticks
    assert sum(s._engine.fires_dispatched for s in (first, second, third)) == 1
    await _assert_ran_once(second, handle.id)


# -- editing a pending one-off ------------------------------------------------------


async def test_pause_and_resume_keep_the_run(build: Build) -> None:
    scheduler = await build()
    run_at = datetime.now(UTC) + HOUR
    await scheduler.schedule_once("noop", run_at=run_at)
    schedule = await _the_schedule(scheduler)
    await scheduler.pause_schedule(schedule.id)
    await scheduler.resume_schedule(schedule.id)
    resumed = await _the_schedule(scheduler)
    assert abs(resumed.next_run_at - run_at) < SECOND


@pytest.mark.parametrize("change", ["queue", "earlier", "past"])
async def test_reschedule_keeps_the_run(build: Build, change: str) -> None:
    scheduler = await build()
    run_at = datetime.now(UTC) + 2 * HOUR
    handle = await scheduler.schedule_once("noop", run_at=run_at)
    schedule = await _the_schedule(scheduler)
    if change == "queue":
        await scheduler.reschedule_schedule(schedule.id, queue="other")
        expected = run_at
    else:
        expected = datetime.now(UTC) + (HOUR if change == "earlier" else -HOUR)
        trigger = {"type": "once", "run_at": expected.isoformat()}
        await scheduler.reschedule_schedule(schedule.id, trigger=trigger)
    assert abs((await _the_schedule(scheduler)).next_run_at - expected) < SECOND
    if change == "past":
        assert await _tick(scheduler) == 1
        await _assert_ran_once(scheduler, handle.id)


# -- runs stuck since an earlier version ----------------------------------------------


async def _stuck(scheduler: Scheduler, policy: str = "fire_once") -> tuple[str, str]:
    """What earlier versions stored for a past ``run_at``: no next fire at all."""
    run_at = datetime.now(UTC) - HOUR
    handle = await scheduler.schedule_once("noop", run_at=run_at, misfire_policy=policy)
    record = await _the_schedule(scheduler)
    record.next_run_at = None
    await scheduler.persistence.save_schedule(record)
    scheduler._note_schedule_saved(record)
    return handle.id, record.id


async def test_stuck_run_stays_until_it_is_resumed(build: Build) -> None:
    scheduler, other = await build(), await build()
    run_id, schedule_id = await _stuck(scheduler)
    assert await _tick(scheduler) == 0  # an upgrade does not fire old work by itself
    assert await _runs(scheduler) == [(run_id, TaskState.SCHEDULED)]

    await scheduler.resume_schedule(schedule_id)
    await scheduler.resume_schedule(schedule_id)
    await asyncio.gather(_tick(scheduler), _tick(other))
    await _assert_ran_once(scheduler, run_id)


async def test_stuck_run_can_be_dropped(build: Build) -> None:
    scheduler = await build()
    run_id, schedule_id = await _stuck(scheduler)
    await scheduler.task_handle(run_id).cancel()
    await scheduler.delete_schedule(schedule_id)
    assert await _tick(scheduler) == 0
    assert await _runs(scheduler) == [(run_id, TaskState.CANCELLED)]


async def test_past_decorator_schedule_does_not_fire(build: Build) -> None:
    """``@schedule(at=...)`` is applied on every start: a past date must not rerun."""
    from taskflow.scheduler.schedules import ScheduleSpec

    scheduler = await build()
    past = (datetime.now(UTC) - HOUR).isoformat()
    spec = ScheduleSpec(trigger={"type": "once", "run_at": past})
    await scheduler._create_schedule("noop", spec)
    assert await _tick(scheduler) == 0
