"""Events and recovery reach every workflow, however many there are (#314)."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any

import pytest
from tests.contract.services import require_postgres, require_redis, reset_postgres
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, Step, Workflow
from taskflow._utils import new_id
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.persistence.protocols import InvocationFilter
from taskflow.workflow import ParallelGroup, runtime


def _stores(backend: str, tmp_path: Any) -> dict[str, Any]:
    if backend == "memory":
        return {}
    classes: tuple[Any, ...]
    options: dict[str, Any] = {}
    if backend == "sqlite":
        target = tmp_path / "events.sqlite3"
        classes = (SQLiteQueue, SQLitePersistence, SQLiteResultStore, SQLiteCoordination)
    elif backend == "redis":
        from taskflow.backends import redis

        target, options = require_redis(), {"prefix": new_id("reach")}
        classes = (
            redis.RedisQueue,
            redis.RedisPersistence,
            redis.RedisResultStore,
            redis.RedisCoordination,
        )
    else:
        from taskflow.backends import postgres

        target, options = require_postgres(), {"pool_size": 2}
        classes = (
            postgres.PostgresQueue,
            postgres.PostgresPersistence,
            postgres.PostgresResultStore,
            postgres.PostgresCoordination,
        )
    names = ("queue", "persistence", "results", "coordination")
    return {name: cls(target, **options) for name, cls in zip(names, classes, strict=True)}


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        pytest.param("redis", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def scheduler(request: pytest.FixtureRequest, tmp_path: Any) -> AsyncIterator[Scheduler]:
    """No worker and no engine: nothing moves unless a test moves it."""
    if request.param == "postgres":
        await reset_postgres(require_postgres())
    built = Scheduler(
        config=fast_config(builtin_worker=False, engine_enabled=False),
        **_stores(request.param, tmp_path),
    )

    async def body(*args: Any) -> None: ...

    built.register(body, name="between")
    await built.start()
    yield built
    await built.stop(grace=1.0)


async def _suspend(
    scheduler: Scheduler, *events: str, copies: int = 1, **options: Any
) -> list[str]:
    """Store *copies* suspended workflows waiting for *events*, one after another."""
    steps = [
        Step(name=f"{event}{n}", wait_for_event=event, **options) for n, event in enumerate(events)
    ]
    handle = await scheduler.run_workflow(Workflow(steps=steps))
    document = await handle.status()
    ids = [handle.id]
    for _ in range(copies - 1):
        ids.append(new_id("wf"))
        await scheduler.persistence.save_workflow_state(ids[-1], {**document, "id": ids[-1]})
    return ids


async def _status(scheduler: Scheduler, workflow_id: str) -> str:
    document = await scheduler.get_workflow(workflow_id)
    assert document is not None
    return str(document["status"])


async def test_event_reaches_workflows_behind_500_others(scheduler) -> None:
    waiting = await _suspend(scheduler, "ok", copies=2)
    await _suspend(scheduler, "other", copies=510)
    waiting += await _suspend(scheduler, "ok", copies=2)
    await scheduler.emit_event("ok")
    assert [await _status(scheduler, w) for w in waiting] == ["completed"] * 4
    page = await scheduler.list_workflows(status="suspended", limit=1)
    assert page.total == 510


async def test_list_that_shrinks_while_workflows_resume(scheduler, monkeypatch) -> None:
    monkeypatch.setattr(runtime, "_SCAN_BATCH", 2, raising=False)
    ids = await _suspend(scheduler, "ok", "ok", copies=9)
    await scheduler.emit_event("ok")
    # Every workflow moved on by exactly one of its two waits.
    for workflow_id in ids:
        document = await scheduler.get_workflow(workflow_id)
        steps = [info["status"] for info in document["state"]["steps"].values()]
        assert steps == ["succeeded", "waiting"]
    await scheduler.emit_event("ok")
    assert {await _status(scheduler, w) for w in ids} == {"completed"}


async def test_workflow_that_resumes_during_delivery_keeps_the_event(
    scheduler, monkeypatch
) -> None:
    """Suspended when the event was emitted, running when delivery gets to it."""
    monkeypatch.setattr(runtime, "_SCAN_BATCH", 1, raising=False)
    steps = [
        Step(name="a", wait_for_event="a"),
        Step(name="between", task="between"),
        Step(name="b", wait_for_event="b"),
    ]
    handles = [await scheduler.run_workflow(Workflow(steps=steps)) for _ in range(4)]
    running = await scheduler.run_workflow(Workflow(steps=[steps[1], steps[2]]))
    deliver = scheduler._workflows.resume_with_event
    visited: list[str] = []

    async def meanwhile(workflow_id: str, **options: Any) -> bool:
        if not visited:  # everything else resumes while the first is served
            for handle in handles:
                if handle.id != workflow_id:
                    await deliver(handle.id, event_type="a", payload=None)
        visited.append(workflow_id)
        return await deliver(workflow_id, **options)

    monkeypatch.setattr(scheduler._workflows, "resume_with_event", meanwhile)
    await scheduler.emit_event("b", {"n": 1})
    assert len(visited) == len(set(visited))
    for handle in handles:
        steps_now = await handle.steps()
        assert steps_now["b"].get("early_event") == {"n": 1}, handle.id
    # It was running all along: events are not kept for it, as documented.
    assert "early_event" not in (await running.steps())["b"]


async def test_event_is_not_delivered_twice_to_a_workflow_that_moves(
    scheduler, monkeypatch
) -> None:
    monkeypatch.setattr(runtime, "_SCAN_BATCH", 1, raising=False)
    steps = [
        Step(name="g1", wait_for_event="ok"),
        Step(name="between", task="between"),
        Step(name="g2", wait_for_event="ok"),
    ]
    handles = [await scheduler.run_workflow(Workflow(steps=steps)) for _ in range(4)]
    await scheduler.emit_event("ok")
    for handle in handles:
        now = await handle.steps()
        assert now["g1"]["status"] == "succeeded" and now["between"]["status"] == "running"
        assert "early_event" not in now["g2"]
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)
    assert page.total == 4


async def test_parallel_waits_get_events_emitted_at_the_same_time(scheduler) -> None:
    group = ParallelGroup([Step(name=n, wait_for_event=n) for n in ("a", "b", "c")])
    handles = [await scheduler.run_workflow(Workflow(steps=[group])) for _ in range(3)]
    await asyncio.gather(*(scheduler.emit_event(name) for name in ("a", "b", "c")))
    assert {await _status(scheduler, h.id) for h in handles} == {"completed"}


async def test_recovery_does_not_starve_while_workflows_keep_arriving(
    scheduler, monkeypatch
) -> None:
    [overdue] = await _suspend(scheduler, "never", wait_timeout=60)
    others = await _suspend(scheduler, "other", copies=5)
    real_now = scheduler.persistence.now

    async def later() -> Any:
        return await real_now() + timedelta(seconds=61)

    monkeypatch.setattr(scheduler.persistence, "now", later)
    template = await scheduler.get_workflow(others[0])
    source = random.Random(3)
    for _ in range(60):
        await scheduler._workflows.recover(limit=2)
        if await _status(scheduler, overdue) == "failed":
            break
        for _arrival in range(2):  # as many arrive as one pass visits
            workflow_id = f"wf_{source.getrandbits(128):032x}"
            await scheduler.persistence.save_workflow_state(
                workflow_id, {**template, "id": workflow_id}
            )
    assert await _status(scheduler, overdue) == "failed"


async def test_recovery_covers_a_shrinking_list_in_one_round(scheduler) -> None:
    ids = await _suspend(scheduler, "never", copies=6, wait_timeout=0)
    for _ in range(3):  # 6 workflows, 2 per pass; each leaves the list when visited
        await scheduler._workflows.recover(limit=2)
    assert {await _status(scheduler, w) for w in ids} == {"failed"}


async def test_overlapping_recovery_passes_share_a_round(scheduler) -> None:
    ids = await _suspend(scheduler, "never", copies=6, wait_timeout=0)
    await asyncio.gather(*(scheduler._workflows.recover(limit=2) for _ in range(3)))
    assert {await _status(scheduler, w) for w in ids} == {"failed"}


async def test_backend_without_iter_workflows_still_delivers(scheduler, monkeypatch) -> None:
    if type(scheduler.persistence).__name__ != "MemoryPersistence":
        pytest.skip("the fallback does not depend on the backend")
    monkeypatch.setattr(type(scheduler.persistence), "iter_workflows", None, raising=False)
    ids = await _suspend(scheduler, "ok", copies=3)
    await scheduler.emit_event("ok")
    await scheduler._workflows.recover()
    assert {await _status(scheduler, w) for w in ids} == {"completed"}
