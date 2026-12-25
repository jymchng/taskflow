"""Regressions guarding the scheduler tick/dispatch optimizations.

The tick path was optimized (cached trigger construction, interned misfire
policies, cached outbox dispatch selection, leaner fire construction). These
tests pin the behavior those fast paths rely on: cached triggers stay pure and
correct (including cron DST handling), caches are bounded, and the engine still
dispatches, advances and completes schedules exactly as before.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow.clock import FakeClock
from taskflow.core.messages import Headers
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.trigger_cache import TriggerCache, freeze_spec
from taskflow.scheduler.triggers import build_trigger

NOW = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)


# --------------------------------------------------------------------------- #
# TriggerCache
# --------------------------------------------------------------------------- #
def test_trigger_cache_reuses_cron_trigger_with_order_independent_key() -> None:
    cache = TriggerCache()
    spec = {"type": "cron", "expression": "*/5 * * * *", "timezone": "UTC"}
    reordered = {"timezone": "UTC", "expression": "*/5 * * * *", "type": "cron"}
    first = cache.get(spec)
    second = cache.get(reordered)
    assert isinstance(first, CronTrigger)
    assert first is second
    assert cache.hits == 1
    assert cache.misses == 1


def test_trigger_cache_keys_on_default_timezone() -> None:
    cache = TriggerCache()
    spec = {"type": "cron", "expression": "0 * * * *"}  # no timezone of its own
    utc = cache.get(spec, "UTC")
    berlin = cache.get(spec, "Europe/Berlin")
    assert utc is not berlin
    assert utc.timezone == "UTC"
    assert berlin.timezone == "Europe/Berlin"
    assert cache.get(spec, "Europe/Berlin") is berlin


def test_trigger_cache_bypasses_cheap_triggers() -> None:
    cache = TriggerCache()
    spec = {"type": "interval", "every": 60.0, "fixed_rate": True}
    first = cache.get(spec)
    second = cache.get(spec)
    assert isinstance(first, IntervalTrigger)
    assert first is not second  # not cached: construction is cheaper than a key
    assert len(cache) == 0
    assert cache.hits == cache.misses == 0


def test_trigger_cache_is_bounded_lru() -> None:
    cache = TriggerCache(maxsize=2)
    specs = [
        {"type": "cron", "expression": f"{minute} * * * *"} for minute in (1, 2, 3)
    ]
    for spec in specs:
        cache.get(spec)
    assert len(cache) == 2
    # The first entry was evicted; asking again is a miss.
    misses = cache.misses
    cache.get(specs[0])
    assert cache.misses == misses + 1
    # The most recent entry is still a hit.
    hits = cache.hits
    cache.get(specs[2])
    assert cache.hits == hits + 1


def test_trigger_cache_does_not_cache_invalid_specs() -> None:
    cache = TriggerCache()
    with pytest.raises(ValueError):
        cache.get({"type": "cron", "expression": "not a cron"})
    assert len(cache) == 0


def test_freeze_spec_handles_nested_structures_and_datetimes() -> None:
    left = {"a": 1, "b": [2, {"c": datetime(2026, 1, 2, 3, 4, tzinfo=UTC)}]}
    right = {"b": [2, {"c": datetime(2026, 1, 2, 3, 4, tzinfo=UTC)}], "a": 1}
    assert freeze_spec(left) == freeze_spec(right)
    assert freeze_spec(left) == freeze_spec(left)
    assert freeze_spec({"a": 1}) != freeze_spec({"a": 2})


def test_cached_cron_matches_fresh_trigger_across_dst() -> None:
    """Cached triggers are shared: DST handling must stay identical."""
    cache = TriggerCache()
    spec = {"type": "cron", "expression": "30 2 * * *", "timezone": "America/New_York"}
    cached = cache.get(spec)
    fresh = build_trigger(spec, default_timezone="America/New_York")
    cursor = datetime(2027, 3, 13, 0, 0, tzinfo=UTC)  # across the spring-forward
    for _ in range(6):
        expected = fresh.next_fire_time(after=cursor)
        assert cached.next_fire_time(after=cursor) == expected
        assert expected is not None
        cursor = expected


# --------------------------------------------------------------------------- #
# Engine tick / dispatch
# --------------------------------------------------------------------------- #
@task()
async def noop() -> int:
    return 1


@pytest.fixture
async def engine_scheduler():
    clock = FakeClock(datetime.now(UTC))
    scheduler = Scheduler(
        config=fast_config(
            engine_enabled=True,
            builtin_worker=False,
            tick_interval=3600.0,
            metrics_enabled=False,
            misfire_grace_seconds=60.0,
        ),
        clock=clock,
    )
    scheduler.register(noop)
    await scheduler.start()
    engine = scheduler._engine
    assert engine is not None
    # Park the background loop: tests drive ticks explicitly.
    engine._stop.set()
    if engine._task is not None:
        await asyncio.wait_for(asyncio.shield(engine._task), timeout=5.0)
    try:
        yield scheduler, clock
    finally:
        await scheduler.stop(grace=2.0)


async def test_tick_once_dispatches_due_schedule_and_drains_outbox(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    schedule = await scheduler.schedule_interval(noop, every=60.0)
    clock.advance(61.0)  # past the first grid fire (anchored at creation)

    ticks_before = engine.ticks
    await engine.tick_once(clock.now())

    assert engine.ticks == ticks_before + 1
    assert engine.schedules_processed == 1
    assert engine.fires_dispatched == 1
    record = await scheduler.get_schedule_record(schedule.id)
    assert record.run_count == 1
    assert record.next_run_at is not None and record.next_run_at > clock.now()
    stats = await scheduler.queue.stats("default")
    # The outbox was drained and relayed to the queue (the fake-clock fire
    # time may be in the real future, so the message can be delayed).
    assert stats.ready + stats.delayed == 1


async def test_tick_once_skips_interval_gated_maintenance(engine_scheduler, monkeypatch) -> None:
    """tick_once is the loop's hot body only: recovery/cleanup/refresh stay in _run."""
    scheduler, clock = engine_scheduler
    engine = scheduler._engine

    async def boom(*args, **kwargs):
        raise AssertionError("interval-gated maintenance ran inside tick_once")

    monkeypatch.setattr(engine, "_recover_delivery_state", boom)
    monkeypatch.setattr(engine, "_run_cleanup", boom)
    monkeypatch.setattr(engine, "_refresh_event_schedules", boom)
    await engine.tick_once(clock.now())


async def test_shared_cron_spec_schedules_fire_independently(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    first = await scheduler.schedule_cron(noop, cron="* * * * *")
    second = await scheduler.schedule_cron(noop, cron="* * * * *")
    # A brand-new schedule has no last_run: its late first fire is dispatched
    # from the persisted due time, the second tick sees a regular due fire.
    clock.advance(61.0)
    await engine.tick_once(clock.now())
    fires_before = engine.fires_dispatched
    assert fires_before == 2
    clock.advance(60.0)

    await engine.tick_once(clock.now())

    assert engine.fires_dispatched - fires_before == 2
    for schedule in (first, second):
        record = await scheduler.get_schedule_record(schedule.id)
        assert record.run_count == 2
        assert record.next_run_at is not None
    from taskflow.persistence.protocols import InvocationFilter

    first_page = await scheduler.persistence.list_invocations(
        InvocationFilter(schedule_id=first.id), limit=10
    )
    second_page = await scheduler.persistence.list_invocations(
        InvocationFilter(schedule_id=second.id), limit=10
    )
    assert len(first_page.items) == len(second_page.items) == 2
    assert {i.id for i in first_page.items}.isdisjoint(i.id for i in second_page.items)


async def test_once_schedule_completes_after_tick(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    await scheduler.schedule_once(noop, run_at=clock.now() + timedelta(seconds=10))
    clock.advance(10.0)

    await engine.tick_once(clock.now())

    record = (await scheduler.list_schedules()).items[0]
    assert record.status is ScheduleStatus.COMPLETED
    assert record.run_count == 1
    assert engine.fires_dispatched == 1


async def test_build_fire_ready_at_reflects_fire_time(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    schedule = await scheduler.schedule_interval(noop, every=60.0)
    record = await scheduler.get_schedule_record(schedule.id)

    future = clock.now() + timedelta(minutes=5)
    invocation, message = await engine._build_fire(record, future)
    assert invocation.scheduled_at == future
    assert invocation.scheduled_fire_time == future
    assert invocation.schedule_id == record.id
    assert message.ready_at == future
    assert message.headers[Headers.SCHEMA_VERSION] == "1"

    past = clock.now() - timedelta(minutes=5)
    _, past_message = await engine._build_fire(record, past)
    assert past_message.ready_at is None


async def test_build_fire_reuses_pre_created_invocation(engine_scheduler) -> None:
    scheduler, clock = engine_scheduler
    engine = scheduler._engine
    await scheduler.schedule_once(noop, run_at=clock.now() + timedelta(seconds=10))
    record = (await scheduler.list_schedules()).items[0]
    existing = await scheduler.persistence.get_invocation(record.options["invocation_id"])
    assert existing is not None

    fire_time = clock.now() + timedelta(seconds=10)
    invocation, message = await engine._build_fire(record, fire_time, existing)
    assert invocation.id == existing.id
    assert invocation.status is TaskState.QUEUED
    assert invocation.scheduled_at == fire_time
    assert message.invocation_id == existing.id


async def test_misfire_policy_is_interned_and_still_validates(engine_scheduler) -> None:
    scheduler, _clock = engine_scheduler
    engine = scheduler._engine
    assert engine._misfire_policy("fire_once") is engine._misfire_policy("fire_once")
    with pytest.raises(ValueError):
        engine._misfire_policy("not-a-policy")


async def test_outbox_dispatch_selection_matches_backend(engine_scheduler) -> None:
    scheduler, _clock = engine_scheduler
    assert scheduler.dispatcher.uses_outbox is True
    assert scheduler._uses_outbox_dispatch() is True

    direct = Scheduler(config=fast_config(engine_enabled=False, builtin_worker=False))
    assert direct._uses_outbox_dispatch() is False
