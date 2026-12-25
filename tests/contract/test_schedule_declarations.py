"""Contract: ``@schedule()`` declarations and their stored schedules.

However often and however many schedulers start on one store, every declaration
has one schedule, and what operators and the engine changed on it survives.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)
from tests.fixtures.helpers import fast_config

from taskflow import CompositeTrigger, schedule, task
from taskflow.core.states import ScheduleStatus
from taskflow.persistence.models import ScheduleRecord
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.declarations import MARKER
from taskflow.scheduler.scheduler import Scheduler

BACKENDS = [
    "memory",
    "sqlite",
    "redis",
    pytest.param("redis-live", marks=pytest.mark.redis),
    pytest.param("postgres", marks=pytest.mark.postgres),
]

TASK = "reports.build"


@pytest.fixture(params=BACKENDS)
async def open_store(request: Any, tmp_path: Any) -> AsyncIterator[Callable[[], Any]]:
    """A factory of independent connections to one store."""
    if request.param == "memory":
        from taskflow.backends.memory import MemoryPersistence

        shared = MemoryPersistence()
        yield lambda: shared
    elif request.param == "sqlite":
        from taskflow.backends.sqlite import SQLitePersistence

        yield lambda: SQLitePersistence(tmp_path / "declarations.sqlite3")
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
        yield lambda: PostgresPersistence(dsn)


def declared(*decorators: Any, name: str = TASK) -> Any:
    @task(name=name)
    async def build() -> None: ...

    for decorator in decorators:
        build = decorator(build)
    return build


async def start(open_store: Callable[[], Any], *functions: Any) -> None:
    """One scheduler process: start with *functions* registered, then stop.

    The engine's first tick may run, so schedules here are due much later.
    """
    scheduler = Scheduler(config=fast_config(builtin_worker=False), persistence=open_store())
    for function in functions:
        scheduler.register(function)
    await scheduler.start()
    await scheduler.stop()


async def start_and_run_due(open_store: Callable[[], Any], *functions: Any) -> None:
    """Like :func:`start`, with a tick for the schedules that are due."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False), persistence=open_store())
    for function in functions:
        scheduler.register(function)
    await scheduler.start()
    await scheduler._engine.stop()
    await scheduler._engine.tick_once()
    await scheduler.stop()


async def stored(open_store: Callable[[], Any]) -> list[ScheduleRecord]:
    store = open_store()
    await store.connect()
    page = await store.list_schedules(limit=1000)
    records = sorted(page.items, key=lambda r: str(r.trigger))
    await store.close()
    return [dataclasses.replace(r) for r in records]


async def save(open_store: Callable[[], Any], record: ScheduleRecord) -> None:
    store = open_store()
    await store.connect()
    await store.save_schedule(record)
    await store.close()


async def delete(open_store: Callable[[], Any], records: list[ScheduleRecord]) -> None:
    store = open_store()
    await store.connect()
    for record in records:
        await store.delete_schedule(record.id)
    await store.close()


async def add_unmarked(open_store: Callable[[], Any], copies: int, **options: Any) -> None:
    """Schedules as versions without declaration markers left them behind."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False), persistence=open_store())
    scheduler.register(declared())
    await scheduler.start()
    for _ in range(copies):
        await scheduler.schedule_interval(TASK, **{"every": 3600.0, **options})
    await scheduler.stop()


# -- one schedule per declaration ------------------------------------------- #


async def test_restarts_keep_one_schedule_and_do_not_touch_it(open_store):
    build = declared(schedule(every=3600.0))
    await start(open_store, build)
    [first] = await stored(open_store)
    await start(open_store, build)
    await start(open_store, build)
    assert await stored(open_store) == [first]


async def test_restart_of_the_same_scheduler_object(open_store):
    scheduler = Scheduler(config=fast_config(builtin_worker=False), persistence=open_store())
    scheduler.register(declared(schedule(every=3600.0)))
    await scheduler.start()
    first = (await scheduler.list_schedules()).items
    await scheduler._sync_declared_schedules()
    assert [r.id for r in (await scheduler.list_schedules()).items] == [r.id for r in first]
    await scheduler.stop()


async def test_schedulers_starting_together_create_one_each(open_store):
    build = declared(schedule(every=3600.0), schedule(cron="0 3 1 1 *"))
    await asyncio.gather(*(start(open_store, build) for _ in range(6)))
    assert len(await stored(open_store)) == 2


async def test_schedulers_starting_together_apply_one_change(open_store):
    await start(open_store, declared(schedule(every=3600.0), schedule(every=7200.0)))
    changed = declared(schedule(every=1800.0), schedule(every=5400.0), schedule(every=9000.0))
    await asyncio.gather(*(start(open_store, changed) for _ in range(6)))
    records = await stored(open_store)
    assert sorted(r.trigger["every"] for r in records) == [1800.0, 5400.0, 9000.0]


async def test_schedulers_starting_together_with_a_time_computed_at_import(open_store):
    now = datetime.now(tz=UTC)
    builds = [
        declared(schedule(every=3600.0, start_at=now + timedelta(hours=1, seconds=i)))
        for i in range(4)
    ]
    await asyncio.gather(*(start(open_store, build) for build in builds))
    assert len(await stored(open_store)) == 1


async def test_different_declarations_are_all_kept(open_store):
    build = declared(
        schedule(every=3600.0),
        schedule(every=3600.0, queue="slow"),
        schedule(cron="0 3 1 1 *"),
    )
    other = declared(schedule(every=3600.0), name="reports.other")
    await start(open_store, build, other)
    await start(open_store, build, other)
    records = await stored(open_store)
    assert len(records) == 4
    assert sorted(r.queue for r in records if r.task_name == TASK) == ["default", "default", "slow"]


async def test_identical_declarations_share_one_schedule_unless_keyed(open_store, caplog):
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, declared(schedule(every=3600.0), schedule(every=3600.0)))
    assert len(await stored(open_store)) == 1
    assert "two identical @schedule() declarations" in caplog.text

    twice = declared(schedule(every=3600.0, key="a"), schedule(every=3600.0, key="b"))
    await start(open_store, twice)
    await start(open_store, twice)
    assert len(await stored(open_store)) == 2


def test_a_key_is_unique_per_task():
    with pytest.raises(ValueError, match="used twice"):
        declared(schedule(every=1.0, key="a"), schedule(every=2.0, key="a"))


# -- what survives, what is updated ----------------------------------------- #


async def test_pause_run_count_and_next_fire_survive(open_store):
    build = declared(schedule(every=3600.0, max_runs=5))
    await start(open_store, build)
    [record] = await stored(open_store)
    record.status = ScheduleStatus.PAUSED
    record.run_count = 3
    record.next_run_at = datetime(2090, 1, 1, tzinfo=UTC)
    await save(open_store, record)
    await start(open_store, build)
    [after] = await stored(open_store)
    assert (after.status, after.run_count) == (ScheduleStatus.PAUSED, 3)
    assert after.next_run_at == datetime(2090, 1, 1, tzinfo=UTC)


async def test_changed_declaration_updates_the_schedule_and_keeps_the_pause(open_store):
    await start(open_store, declared(schedule(every=3600.0)))
    [before] = await stored(open_store)
    before.status = ScheduleStatus.PAUSED
    before.run_count = 7
    await save(open_store, before)
    await start(open_store, declared(schedule(every=36000.0)))
    [after] = await stored(open_store)
    assert after.id == before.id
    assert after.trigger["every"] == 36000.0
    assert after.next_run_at > before.next_run_at
    assert (after.status, after.run_count) == (ScheduleStatus.PAUSED, 7)


async def test_console_edits_survive_except_fields_the_code_changes(open_store):
    await start(open_store, declared(schedule(every=3600.0, max_runs=5, misfire_policy="skip")))
    [record] = await stored(open_store)
    record.trigger = {**record.trigger, "every": 7200.0}
    record.max_runs = 50
    record.next_run_at = datetime(2090, 1, 1, tzinfo=UTC)
    await save(open_store, record)

    await start(open_store, declared(schedule(every=3600.0, max_runs=5, misfire_policy="skip")))
    [same] = await stored(open_store)
    assert (same.trigger["every"], same.max_runs) == (7200.0, 50)

    await start(open_store, declared(schedule(every=3600.0, max_runs=9, misfire_policy="skip")))
    [after] = await stored(open_store)
    assert (after.trigger["every"], after.max_runs) == (7200.0, 9)
    assert after.next_run_at == datetime(2090, 1, 1, tzinfo=UTC)


async def test_reordered_declarations_keep_their_own_state(open_store):
    a, b = schedule(every=3600.0), schedule(every=7200.0)
    await start(open_store, declared(a, b))
    record = next(r for r in await stored(open_store) if r.trigger["every"] == 3600.0)
    record.status = ScheduleStatus.PAUSED
    await save(open_store, record)
    await start(open_store, declared(schedule(every=1800.0), b, a))
    states = {r.trigger["every"]: r.status.value for r in await stored(open_store)}
    assert states == {1800.0: "active", 3600.0: "paused", 7200.0: "active"}


async def test_key_identifies_a_declaration_through_any_edit(open_store):
    await start(open_store, declared(schedule(every=3600.0, key="a"), schedule(every=7200.0)))
    before = {r.trigger["every"]: r.id for r in await stored(open_store)}
    edited = declared(schedule(every=60000.0), schedule(cron="0 3 1 1 *", key="a"))
    await start(open_store, edited)
    after = {r.trigger["type"]: r.id for r in await stored(open_store)}
    assert after == {"cron": before[3600.0], "interval": before[7200.0]}


async def test_used_up_schedule_stays_finished_until_the_code_allows_more(open_store):
    await start(open_store, declared(schedule(every=3600.0, max_runs=2)))
    [record] = await stored(open_store)
    record.status, record.run_count = ScheduleStatus.COMPLETED, 2
    await save(open_store, record)
    await start(open_store, declared(schedule(every=3600.0, max_runs=2)))
    [same] = await stored(open_store)
    assert same.status is ScheduleStatus.COMPLETED
    await start(open_store, declared(schedule(every=3600.0, max_runs=4)))
    [more] = await stored(open_store)
    assert (more.status, more.run_count) == (ScheduleStatus.ACTIVE, 2)


async def test_cancelled_schedule_is_not_revived_by_a_change(open_store):
    await start(open_store, declared(schedule(every=3600.0)))
    [record] = await stored(open_store)
    record.status = ScheduleStatus.COMPLETED
    await save(open_store, record)
    await start(open_store, declared(schedule(every=7200.0)))
    [after] = await stored(open_store)
    assert (after.trigger["every"], after.status) == (7200.0, ScheduleStatus.COMPLETED)


async def test_moved_one_shot_fires_again(open_store):
    await start(open_store, declared(schedule(at=datetime(2090, 1, 1, tzinfo=UTC))))
    [record] = await stored(open_store)
    record.status, record.run_count = ScheduleStatus.COMPLETED, 1
    record.last_run_at = datetime.now(tz=UTC)
    await save(open_store, record)
    moved = datetime(2091, 1, 1, tzinfo=UTC)
    await start(open_store, declared(schedule(at=moved)))
    [after] = await stored(open_store)
    assert (after.status, after.next_run_at) == (ScheduleStatus.ACTIVE, moved)


@pytest.mark.parametrize("change", [{"timezone": "Europe/Berlin"}, {"start_at": True}, {"at": True}])
async def test_overdue_one_shot_still_fires_when_its_declaration_changes(open_store, change):
    """No scheduler ran when it was due, and the next one starts with new code."""
    run_at = datetime.now(tz=UTC) - timedelta(minutes=5)
    await start(open_store, declared(schedule(at=run_at + timedelta(days=365))))
    [record] = await stored(open_store)
    record.next_run_at = run_at
    record.trigger = {**record.trigger, "run_at": run_at.isoformat()}
    applied = record.options[MARKER]["applied"]
    applied["trigger"] = record.trigger
    await save(open_store, record)

    options: dict[str, Any] = {"at": run_at, **change}
    if "start_at" in change:
        options["start_at"] = run_at - timedelta(days=1)
    elif "at" in change:
        options["at"] = run_at + timedelta(minutes=1)
    await start_and_run_due(open_store, declared(schedule(**options)))
    [after] = await stored(open_store)
    assert (after.status, after.run_count) == (ScheduleStatus.COMPLETED, 1)


async def test_past_one_shot_does_not_fire(open_store):
    past = datetime.now(tz=UTC) - timedelta(minutes=5)
    await start(open_store, declared(schedule(at=datetime(2090, 1, 1, tzinfo=UTC))))
    await start_and_run_due(open_store, declared(schedule(at=past)))
    [after] = await stored(open_store)
    assert after.run_count == 0


@pytest.mark.parametrize(
    ("change", "due_in"),
    [({"queue": "slow"}, 3600), ({"every": 7200.0}, 7200), ({"max_runs": 1}, None)],
    ids=["queue", "trigger", "max_runs"],
)
async def test_declaration_changed_while_the_schedule_fires(open_store, change, due_in):
    """A new release starts while an old scheduler has just dispatched the run."""
    old = Scheduler(config=fast_config(builtin_worker=False), persistence=open_store())
    old.register(declared(schedule(every=3600.0)))
    await old.start()
    await old._engine.stop()  # ticks are driven by hand
    [record] = (await old.persistence.list_schedules()).items
    record.next_run_at = datetime.now(tz=UTC) - timedelta(milliseconds=100)
    await old.persistence.save_schedule(record)
    submit = old._engine._submit

    async def submit_during_a_deployment(*args: Any) -> None:
        await submit(*args)
        await start(open_store, declared(schedule(**{"every": 3600.0, **change})))

    old._engine._submit = submit_during_a_deployment
    before = datetime.now(tz=UTC)
    await old._engine.tick_once()
    runs = await old.list_tasks(task_name=TASK)
    [after] = await stored(open_store)
    await old.stop()

    assert runs.total == after.run_count == 1
    assert after.locked_by is None  # or nothing could fire until the claim expires
    if due_in is None:
        assert after.status is ScheduleStatus.COMPLETED
    else:
        assert after.status is ScheduleStatus.ACTIVE
        assert abs((after.next_run_at - before).total_seconds() - due_in) < 30
    for name, value in change.items():
        assert (after.trigger[name] if name == "every" else getattr(after, name)) == value


async def test_removed_declaration_is_kept_and_reported(open_store, caplog):
    await start(open_store, declared(schedule(every=3600.0)))
    [record] = await stored(open_store)
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, declared())
    [kept] = await stored(open_store)
    assert (kept.id, kept.status) == (record.id, ScheduleStatus.ACTIVE)
    assert "no longer declares" in caplog.text and record.id in caplog.text

    # A new declaration must not inherit the state of the removed one ...
    await start(open_store, declared(schedule(every=7200.0)))
    assert len(await stored(open_store)) == 2
    # ... but declaring the same thing again picks it up.
    await start(open_store, declared(schedule(every=7200.0), schedule(every=3600.0)))
    records = await stored(open_store)
    assert len(records) == 2
    assert not any(r.options[MARKER].get("removed") for r in records)


# -- schedules of earlier versions ------------------------------------------ #


async def test_single_old_schedule_is_adopted(open_store):
    await add_unmarked(open_store, 1)
    [old] = await stored(open_store)
    old.status, old.run_count = ScheduleStatus.PAUSED, 4
    await save(open_store, old)
    build = declared(schedule(every=3600.0))
    await asyncio.gather(*(start(open_store, build) for _ in range(3)))
    [after] = await stored(open_store)
    assert (after.id, after.status, after.run_count) == (old.id, ScheduleStatus.PAUSED, 4)
    assert after.next_run_at == old.next_run_at


async def test_several_old_copies_are_reported_not_joined(open_store, caplog):
    await add_unmarked(open_store, 3)
    before = await stored(open_store)
    build = declared(schedule(every=3600.0))
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, build)
    after = await stored(open_store)
    assert sorted(r.id for r in after) == sorted(r.id for r in before)
    assert not any(MARKER in r.options for r in after)
    assert all(r.id in caplog.text for r in before)

    # The documented cleanup: delete all but one, then restart.
    await delete(open_store, before[1:])
    await start(open_store, build)
    [kept] = await stored(open_store)
    assert kept.id == before[0].id and MARKER in kept.options


async def test_edited_old_copy_is_not_joined_either(open_store, caplog):
    await add_unmarked(open_store, 1, max_runs=99)
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, declared(schedule(every=3600.0)))
    [record] = await stored(open_store)
    assert record.max_runs == 99 and MARKER not in record.options
    assert "was not applied" in caplog.text


async def test_unrelated_schedules_of_the_task_do_not_get_in_the_way(open_store):
    await add_unmarked(open_store, 1, every=99999.0)
    await add_unmarked(open_store, 1, kwargs={"report_id": 1})
    await start(open_store, declared(schedule(every=3600.0)))
    records = await stored(open_store)
    assert len(records) == 3
    assert sum(MARKER in r.options for r in records) == 1


# -- composite triggers that 0.3.0 stored in UTC ----------------------------- #


def morning(zone: Any, **options: Any) -> Any:
    """Daily at 9 in *zone*, except on 1 January."""
    trigger = CompositeTrigger(
        operator="or",
        triggers=(CronTrigger("0 9 * * *", timezone=zone), CronTrigger("0 12 * * 6")),
        exclude=(CompositeTrigger("or", (CronTrigger("* * 1 1 *", timezone=zone),)),),
    )
    return schedule(composite=trigger, **options)


NEW_YORK = ZoneInfo("America/New_York")


async def add_as_0_3(open_store: Callable[[], Any], copies: int, **changes: Any) -> None:
    """What 0.3.0 stored for ``morning(<any ZoneInfo>)``: the zone was lost."""
    keys = [f"old-{number}" for number in range(copies)]
    await start(open_store, declared(*(morning("UTC", key=key) for key in keys)))
    for record in await stored(open_store):
        if MARKER in record.options:
            await save(open_store, dataclasses.replace(record, options={}, **changes))


def zones(record: ScheduleRecord) -> tuple[str, str]:
    trigger = record.trigger
    return trigger["triggers"][0]["timezone"], trigger["exclude"][0]["triggers"][0]["timezone"]


async def test_composite_of_0_3_gets_its_timezone_and_keeps_its_state(open_store, caplog):
    await add_as_0_3(open_store, 1, status=ScheduleStatus.PAUSED, run_count=4)
    [old] = await stored(open_store)
    assert zones(old) == ("UTC", "UTC")
    build = declared(morning(NEW_YORK))
    with caplog.at_level(logging.INFO, logger="taskflow.scheduler"):
        await asyncio.gather(*(start(open_store, build) for _ in range(4)))
    [after] = await stored(open_store)
    assert (after.id, after.status, after.run_count) == (old.id, ScheduleStatus.PAUSED, 4)
    assert zones(after) == ("America/New_York", "America/New_York")
    assert after.next_run_at.astimezone(NEW_YORK).hour == 9 or after.next_run_at.hour == 12
    lines = [r.getMessage() for r in caplog.records if old.id in r.getMessage()]
    assert len(lines) == 1 and "stored as UTC" in lines[0]

    await start(open_store, build)
    assert await stored(open_store) == [after]


async def test_used_up_composite_of_0_3_does_not_start_again(open_store):
    used_up = {"status": ScheduleStatus.COMPLETED, "run_count": 2, "max_runs": 2}
    await add_as_0_3(open_store, 1, **used_up)
    await start(open_store, declared(morning(NEW_YORK, max_runs=2)))
    [after] = await stored(open_store)
    assert (after.status, after.run_count) == (ScheduleStatus.COMPLETED, 2)


async def test_copies_of_a_0_3_composite_are_reported_until_one_is_left(open_store, caplog):
    await add_as_0_3(open_store, 3)
    before = await stored(open_store)
    build = declared(morning(NEW_YORK))
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, build)
    assert await stored(open_store) == before
    assert all(record.id in caplog.text for record in before)
    assert "taskflow schedule delete" in caplog.text

    await delete(open_store, before[1:])
    await start(open_store, build)
    [kept] = await stored(open_store)
    assert (kept.id, zones(kept)[0]) == (before[0].id, "America/New_York")


async def test_edited_composite_of_0_3_is_reported_not_changed(open_store, caplog):
    await add_as_0_3(open_store, 1, max_runs=99)
    before = await stored(open_store)
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, declared(morning(NEW_YORK)))
    assert await stored(open_store) == before
    assert before[0].id in caplog.text


@pytest.mark.parametrize("other", ["UTC", ZoneInfo("Europe/Berlin")], ids=["utc", "berlin"])
async def test_0_3_composites_of_two_declarations_are_not_guessed(open_store, caplog, other):
    """0.3.0 stored both alike, so nobody can tell which record is which."""
    await add_as_0_3(open_store, 2)
    before = await stored(open_store)
    build = declared(morning(NEW_YORK), morning(other))
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, build)
    assert await stored(open_store) == before
    assert "Delete all of them" in caplog.text

    await delete(open_store, before)
    await start(open_store, build)
    assert sorted(zones(r)[0] for r in await stored(open_store)) == sorted(
        ["America/New_York", str(other)]
    )


async def test_a_declaration_that_is_utc_keeps_its_own_schedule(open_store):
    await add_as_0_3(open_store, 1)
    [old] = await stored(open_store)
    await start(open_store, declared(morning(NEW_YORK), morning("UTC")))
    records = {zones(r)[0]: r for r in await stored(open_store)}
    assert len(records) == 2 and records["UTC"].id == old.id


async def test_a_clone_of_a_utc_declaration_is_not_taken_over(open_store):
    await start(open_store, declared(morning("UTC")))
    [original] = await stored(open_store)
    clone = dataclasses.replace(original, id="sch_clone", options={})
    await save(open_store, clone)
    await start(open_store, declared(morning("UTC"), morning(NEW_YORK)))
    records = {r.id: r for r in await stored(open_store)}
    assert len(records) == 3
    assert zones(records["sch_clone"]) == ("UTC", "UTC")
    assert MARKER not in records["sch_clone"].options


async def test_a_timezone_name_never_takes_a_utc_schedule(open_store):
    """0.3.0 stored names correctly, so a UTC schedule is a different one."""
    await add_as_0_3(open_store, 1)
    [old] = await stored(open_store)
    await start(open_store, declared(morning("America/New_York")))
    records = {r.id: r for r in await stored(open_store)}
    assert len(records) == 2 and zones(records[old.id]) == ("UTC", "UTC")


async def test_a_second_schedule_added_by_a_development_version_is_reported(open_store, caplog):
    build = declared(morning(NEW_YORK))
    await start(open_store, build)
    [ours] = await stored(open_store)
    old_trigger = {
        **ours.trigger,
        "triggers": [{**m, "timezone": "UTC"} for m in ours.trigger["triggers"]],
        "exclude": [
            {**c, "triggers": [{**m, "timezone": "UTC"} for m in c["triggers"]]}
            for c in ours.trigger["exclude"]
        ],
    }
    await save(
        open_store, dataclasses.replace(ours, id="sch_old", trigger=old_trigger, options={})
    )
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        await start(open_store, build)
    assert len(await stored(open_store)) == 2
    assert "sch_old" in caplog.text


# -- the backend operation --------------------------------------------------- #


async def test_compare_and_save(open_store):
    store = open_store()
    await store.connect()
    now = datetime.now(tz=UTC)
    record = ScheduleRecord(
        id="s",
        task_name=TASK,
        trigger={"type": "interval", "every": 60.0},
        next_run_at=now - timedelta(seconds=1),
        created_at=now,
    )
    inserts = await asyncio.gather(
        *(
            store.compare_and_save_schedule(dataclasses.replace(record), expected_revision=None)
            for _ in range(5)
        )
    )
    assert sorted(inserts) == [False] * 4 + [True]
    loaded = dataclasses.replace(await store.get_schedule("s"))

    # An engine claims it, which leaves the revision alone: the claim must hold.
    assert await store.claim_due_schedules(now=now, scheduler_id="a", lease_seconds=60)
    edited = dataclasses.replace(loaded, queue="slow")
    assert await store.compare_and_save_schedule(edited, expected_revision=loaded.revision)
    fresh = await store.get_schedule("s")
    assert (fresh.queue, fresh.locked_by) == ("slow", "a")
    assert fresh.revision == edited.revision == loaded.revision + 1
    assert await store.claim_due_schedules(now=now, scheduler_id="b", lease_seconds=60) == []

    stale = dataclasses.replace(loaded, queue="stale")
    assert not await store.compare_and_save_schedule(stale, expected_revision=loaded.revision)
    assert (await store.get_schedule("s")).queue == "slow"
    missing = dataclasses.replace(loaded, id="gone")
    assert not await store.compare_and_save_schedule(missing, expected_revision=0)
    assert await store.get_schedule("gone") is None
    await store.close()


async def test_backend_without_compare_and_save_still_keeps_one_schedule():
    from taskflow.backends.memory import MemoryPersistence

    class ThirdParty(MemoryPersistence):
        compare_and_save_schedule = None

    shared = ThirdParty()
    await asyncio.gather(
        *(start(lambda: shared, declared(schedule(every=3600.0))) for _ in range(3))
    )
    await start(lambda: shared, declared(schedule(every=7200.0)))
    [record] = await stored(lambda: shared)
    assert record.trigger["every"] == 7200.0
