"""wait_for_event steps: timeouts, tasks that wait, and several waits (#257)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta
from typing import Any

import pytest
from tests.contract.services import require_postgres, require_redis, reset_postgres
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, Step, Workflow
from taskflow._utils import new_id
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.workflow import ParallelGroup

pytestmark = pytest.mark.integration

Received = dict[str, list[tuple[Any, ...]]]


def _stores(backend: str, tmp_path: Any) -> dict[str, Any]:
    if backend == "memory":
        return {}
    if backend == "sqlite":
        path = tmp_path / "waits.sqlite3"
        return {
            "queue": SQLiteQueue(path),
            "persistence": SQLitePersistence(path),
            "results": SQLiteResultStore(path),
            "coordination": SQLiteCoordination(path),
        }
    if backend == "redis":
        from taskflow.backends.redis import (
            RedisCoordination,
            RedisPersistence,
            RedisQueue,
            RedisResultStore,
        )

        url, prefix = require_redis(), new_id("waits")
        return {
            "queue": RedisQueue(url, prefix=prefix),
            "persistence": RedisPersistence(url, prefix=prefix),
            "results": RedisResultStore(url, prefix=prefix),
            "coordination": RedisCoordination(url, prefix=prefix),
        }
    from taskflow.backends.postgres import (
        PostgresCoordination,
        PostgresPersistence,
        PostgresQueue,
        PostgresResultStore,
    )

    dsn = require_postgres()
    return {
        "queue": PostgresQueue(dsn, pool_size=2),
        "persistence": PostgresPersistence(dsn, pool_size=2),
        "results": PostgresResultStore(dsn, pool_size=2),
        "coordination": PostgresCoordination(dsn, pool_size=2),
    }


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        pytest.param("redis", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def scheduler(request: pytest.FixtureRequest, tmp_path: Any) -> AsyncIterator[Scheduler]:
    """A worker but no engine, whose own recovery pass at startup would overlap
    the passes that the tests make."""
    if request.param == "postgres":
        await reset_postgres(require_postgres())
    built = Scheduler(
        config=fast_config(builtin_worker=False, engine_enabled=False),
        **_stores(request.param, tmp_path),
    )
    async with Sandbox(scheduler=built) as sandbox:
        yield sandbox.scheduler


@pytest.fixture
def received() -> Received:
    return {}


@pytest.fixture
def record(scheduler: Scheduler, received: Received) -> Callable[..., str]:
    """Register a task that records its arguments and returns ``fn(*args)``."""

    def _record(name: str, fn: Callable[..., Any] = lambda *args: None) -> str:
        async def body(*args: Any) -> Any:
            received.setdefault(name, []).append(args)
            return fn(*args)

        scheduler.register(body, name=name)
        return name

    return _record


@pytest.fixture
def later(scheduler: Scheduler, monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    """Move the backend clock, as the workflow runtime sees it, forward."""
    real_now = scheduler.persistence.now
    offset = [0.0]

    async def now() -> datetime:
        return (await real_now()) + timedelta(seconds=offset[0])

    monkeypatch.setattr(scheduler.persistence, "now", now)

    def _later(seconds: float) -> None:
        offset[0] += seconds

    return _later


async def _run(scheduler: Scheduler, *steps: Any, **inputs: Any) -> tuple[Any, dict[str, Any]]:
    handle = await scheduler.run_workflow(Workflow(steps=list(steps)), **inputs)
    return handle, await handle.wait(timeout=10, poll=0.02)


async def _settled(handle: Any) -> dict[str, Any]:
    return await handle.wait(timeout=10, poll=0.02)


def _statuses(state: dict[str, Any]) -> dict[str, str]:
    return {name: info["status"] for name, info in state["state"]["steps"].items()}


# -- a step with a task and wait_for_event ----------------------------------------
async def test_task_runs_after_its_event_with_the_payload(scheduler, record, received) -> None:
    handle, state = await _run(
        scheduler,
        Step(task=record("first", lambda: "from first")),
        Step(task=record("approve", lambda p: f"by {p['by']}"), wait_for_event="ok"),
        Step(task=record("next")),
    )
    assert state["status"] == "suspended"
    assert "approve" not in received
    await scheduler.emit_event("ok", {"by": "bob"})
    assert (await _settled(handle))["status"] == "completed"
    assert received["approve"] == [({"by": "bob"},)]
    assert received["next"] == [("by bob",)]  # the task's result, not the payload


async def test_declared_args_win_over_the_payload(scheduler, record, received) -> None:
    handle, _ = await _run(
        scheduler, Step(task=record("approve"), args=(7,), wait_for_event="ok"), order_id=1
    )
    await scheduler.emit_event("ok", {"by": "bob"})
    assert (await _settled(handle))["status"] == "completed"
    assert received["approve"] == [(7,)]


async def test_manual_resume_runs_the_task_without_a_payload(scheduler, record, received) -> None:
    handle, _ = await _run(scheduler, Step(task=record("approve"), wait_for_event="ok"))
    assert await scheduler.resume_workflow(handle.id) is True
    assert (await _settled(handle))["status"] == "completed"
    assert received["approve"] == [()]


@pytest.mark.parametrize("items", [[1, 2], []])
async def test_map_runs_after_its_event(scheduler, record, received, items) -> None:
    handle, state = await _run(
        scheduler,
        Step(task=record("each", lambda x: x), map_over=items, wait_for_event="ok"),
        Step(task=record("next")),
    )
    assert state["status"] == "suspended"
    await scheduler.emit_event("ok")
    assert (await _settled(handle))["status"] == "completed"
    assert sorted(received.get("each", [])) == [(item,) for item in items]
    assert received["next"] == [(items,)]


async def test_retry_reruns_the_task_without_waiting_again(scheduler, record, received) -> None:
    outcomes = [RuntimeError("no"), "yes"]

    def approve(payload: Any) -> str:
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    handle, _ = await _run(scheduler, Step(task=record("approve", approve), wait_for_event="ok"))
    await scheduler.emit_event("ok", {"by": "bob"})
    assert (await _settled(handle))["status"] == "failed"
    assert await handle.retry() is True
    assert (await _settled(handle))["status"] == "completed"
    assert received["approve"] == [({"by": "bob"},)] * 2


# -- wait_timeout --------------------------------------------------------------------
async def test_timeout_fails_the_step_and_the_workflow(scheduler, record, received, later) -> None:
    handle, _ = await _run(
        scheduler,
        Step(task=record("first"), compensation=record("undo")),
        Step(name="gate", wait_for_event="ok", wait_timeout=60),
        Step(task=record("next")),
    )
    later(59)
    await scheduler._workflows.recover()
    assert (await handle.status())["status"] == "suspended"

    later(2)
    await scheduler._workflows.recover()
    async with asyncio.timeout(10):
        while (await handle.status())["status"] != "failed":
            await asyncio.sleep(0.02)
    state = await handle.status()
    assert _statuses(state) == {"first": "succeeded", "gate": "failed", "next": "cancelled"}
    assert "timed out" in state["state"]["steps"]["gate"]["error"]
    assert "waiting_on" not in state["state"]
    assert len(received["undo"]) == 1 and "next" not in received


async def test_engine_applies_the_timeout() -> None:
    config = fast_config(builtin_worker=False, cleanup_interval=0.05)
    async with Sandbox(scheduler=Scheduler(config=config)) as sandbox:
        handle = await sandbox.scheduler.run_workflow(
            Workflow(steps=[Step(name="gate", wait_for_event="ok", wait_timeout=0.3)])
        )
        assert (await handle.status())["status"] == "suspended"
        async with asyncio.timeout(10):
            while (await handle.status())["status"] != "failed":
                await asyncio.sleep(0.02)


async def test_timeout_follows_on_failure_continue(scheduler, record, received, later) -> None:
    handle, _ = await _run(
        scheduler,
        ParallelGroup(
            [
                Step(name="gate", wait_for_event="ok", wait_timeout=60, on_failure="continue"),
                Step(task=record("side"), name="side"),
            ]
        ),
        Step(task=record("strict"), name="strict"),
        Step(
            task=record("lenient"),
            name="lenient",
            depends_on=("gate", "side"),
            condition="any_success",
        ),
    )
    later(61)
    await scheduler._workflows.recover()
    state = await _settled(handle)
    assert state["status"] == "completed"
    assert _statuses(state) == {
        "gate": "failed",
        "side": "succeeded",
        "strict": "skipped",
        "lenient": "succeeded",
    }


async def test_event_after_the_timeout_is_too_late(scheduler, record, received, later) -> None:
    handle, _ = await _run(
        scheduler,
        Step(name="gate", wait_for_event="ok", wait_timeout=60),
        Step(task=record("next")),
    )
    later(61)
    await scheduler.emit_event("ok")  # before any recovery pass noticed the timeout
    state = await _settled(handle)
    assert state["status"] == "failed" and received == {}


async def test_event_before_the_timeout_wins(scheduler, record, received, later) -> None:
    handle, _ = await _run(
        scheduler,
        Step(task=record("approve"), wait_for_event="ok", wait_timeout=60),
        Step(task=record("next")),
    )
    later(30)
    await scheduler.emit_event("ok")
    assert (await _settled(handle))["status"] == "completed"
    later(60)
    await scheduler._workflows.recover()
    assert (await handle.status())["status"] == "completed"


async def test_retry_after_a_timeout_waits_again(scheduler, record, received, later) -> None:
    handle, _ = await _run(
        scheduler,
        Step(name="gate", wait_for_event="ok", wait_timeout=60),
        Step(task=record("next")),
    )
    later(61)
    await scheduler._workflows.recover()
    assert (await _settled(handle))["status"] == "failed"
    assert await handle.retry() is True
    assert (await _settled(handle))["status"] == "suspended"
    later(30)
    await scheduler._workflows.recover()
    assert (await handle.status())["status"] == "suspended"
    await scheduler.emit_event("ok")
    assert (await _settled(handle))["status"] == "completed"


# -- several waits ----------------------------------------------------------------------
@pytest.mark.parametrize("order", [("a", "b"), ("b", "a")])
async def test_parallel_waits_accept_events_in_any_order(
    scheduler, record, received, order
) -> None:
    handle, _ = await _run(
        scheduler,
        ParallelGroup([Step(name="g1", wait_for_event="a"), Step(name="g2", wait_for_event="b")]),
        Step(task=record("join")),
    )
    for event in order:
        assert (await handle.status())["status"] == "suspended"
        await scheduler.emit_event(event, {"from": event})
    assert (await _settled(handle))["status"] == "completed"
    assert received["join"] == [([{"from": "a"}, {"from": "b"}],)]


async def test_simultaneous_events_are_not_lost(scheduler, record, received) -> None:
    names = [f"e{n}" for n in range(5)]
    handle, _ = await _run(
        scheduler,
        ParallelGroup([Step(name=name, wait_for_event=name) for name in names]),
        Step(task=record("join")),
    )
    await asyncio.gather(*(scheduler.emit_event(name, {"from": name}) for name in names))
    assert (await _settled(handle))["status"] == "completed"
    assert received["join"] == [([{"from": name} for name in names],)]


async def test_event_for_a_later_wait_is_kept(scheduler, record, received) -> None:
    handle, _ = await _run(
        scheduler,
        Step(name="g1", wait_for_event="a"),
        Step(task=record("between")),
        Step(task=record("approve"), wait_for_event="b", name="g2"),
        Step(name="g3", wait_for_event="c"),
        Step(task=record("next")),
    )
    await scheduler.emit_event("b", {"n": 1})
    await scheduler.emit_event("b", {"n": 2})  # one is enough; the first counts
    assert _statuses(await handle.status())["g1"] == "waiting"
    assert received == {}
    await scheduler.emit_event("a")
    async with asyncio.timeout(10):
        while _statuses(await handle.status())["g3"] != "waiting":
            await asyncio.sleep(0.02)
    await scheduler.emit_event("c", {"n": 3})
    assert (await _settled(handle))["status"] == "completed"
    assert received["approve"] == [({"n": 1},)]
    assert received["next"] == [({"n": 3},)]


async def test_one_event_does_not_satisfy_two_consecutive_waits(scheduler, record) -> None:
    handle, _ = await _run(
        scheduler, Step(name="g1", wait_for_event="ok"), Step(name="g2", wait_for_event="ok")
    )
    await scheduler.emit_event("ok")
    state = await _settled(handle)
    assert state["status"] == "suspended"
    assert _statuses(state) == {"g1": "succeeded", "g2": "waiting"}
    await scheduler.emit_event("ok")
    assert (await _settled(handle))["status"] == "completed"


async def test_one_event_reaches_every_step_waiting_for_it(scheduler, record, received) -> None:
    handle, _ = await _run(
        scheduler,
        ParallelGroup([Step(name="g1", wait_for_event="ok"), Step(name="g2", wait_for_event="ok")]),
        Step(task=record("join")),
    )
    await scheduler.emit_event("ok", {"n": 1})
    assert (await _settled(handle))["status"] == "completed"
    assert received["join"] == [([{"n": 1}, {"n": 1}],)]


async def test_each_parallel_wait_has_its_own_timeout(scheduler, record, received, later) -> None:
    handle, _ = await _run(
        scheduler,
        ParallelGroup(
            [
                Step(name="g1", wait_for_event="a"),
                Step(name="g2", wait_for_event="b", wait_timeout=60, on_failure="continue"),
            ]
        ),
    )
    later(61)
    await scheduler._workflows.recover()
    state = await _settled(handle)
    assert state["status"] == "suspended"
    assert _statuses(state) == {"g1": "waiting", "g2": "failed"}
    assert state["state"]["waiting_on"] == {"step": "g1", "event_type": "a"}
    await scheduler.emit_event("a")
    assert (await _settled(handle))["status"] == "completed"


# -- workflows suspended by 0.3.0 and earlier -----------------------------------------
async def _suspended_by_an_older_version(scheduler: Scheduler, *steps: Any) -> Any:
    """What the old runtime left behind: only the first ready wait is marked."""
    handle, state = await _run(scheduler, *steps)
    first, *rest = [i for i in state["state"]["steps"].values() if i["status"] == "waiting"]
    first.pop("wait_deadline", None)
    first["wait_started_at"] = "2020-01-01T00:00:00+00:00"
    for info in rest:
        info["status"] = "pending"
        for key in ("wait_event", "wait_started_at", "wait_deadline"):
            info.pop(key, None)
    revision = state.pop("revision")
    assert await scheduler.persistence.save_workflow_state(
        handle.id, state, expected_revision=revision
    )
    return handle


async def test_old_suspended_workflow_resumes(scheduler, record, received) -> None:
    handle = await _suspended_by_an_older_version(
        scheduler,
        ParallelGroup(
            [
                Step(task=record("approve"), name="g1", wait_for_event="a"),
                Step(name="g2", wait_for_event="b"),
            ]
        ),
        Step(task=record("next")),
    )
    await scheduler.emit_event("b", {"n": 2})  # was lost before
    await scheduler.emit_event("a", {"n": 1})
    assert (await _settled(handle))["status"] == "completed"
    assert received["approve"] == [({"n": 1},)]
    assert received["next"] == [([None, {"n": 2}],)]


async def test_old_wait_gets_its_full_timeout_after_the_upgrade(scheduler, record, later) -> None:
    handle = await _suspended_by_an_older_version(
        scheduler, Step(name="gate", wait_for_event="ok", wait_timeout=60)
    )
    await scheduler._workflows.recover()
    later(59)
    await scheduler._workflows.recover()
    assert (await handle.status())["status"] == "suspended"
    later(2)
    await scheduler._workflows.recover()
    assert (await _settled(handle))["status"] == "failed"
