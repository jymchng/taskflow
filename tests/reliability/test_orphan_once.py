"""``schedule_once`` stores its run and its schedule together or not at all (#326).

A process that died between the two writes left a run that stays SCHEDULED
forever. The death is simulated at each write a backend can make.
"""

from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)
from tests.fixtures.helpers import fast_config
from tests.fixtures.typed_args import TYPED_VALUES, describe
from tests.reliability.test_redis_crash_points import crash_after

from taskflow import Scheduler
from taskflow.backends.memory import MemoryPersistence, MemoryQueue
from taskflow.core.states import TaskState
from taskflow.persistence.protocols import InvocationFilter
from taskflow.worker.worker import Worker

SECOND = timedelta(seconds=1)


class Crash(Exception):
    """The simulated death of the process."""


@dataclasses.dataclass
class Store:
    build: Callable[[], Awaitable[Scheduler]]
    #: Dies at the n-th write (memory: call) of the enclosed block.
    crash_at: Callable[[Scheduler, int], AbstractAsyncContextManager[None]]


@asynccontextmanager
async def _crash_memory(scheduler: Scheduler, writes: int) -> AsyncIterator[None]:
    """Memory writes cannot be interrupted, so die before the n-th save call."""
    persistence, remaining = scheduler.persistence, writes
    names = [n for n in dir(persistence) if n.startswith("save_")]
    originals = {n: getattr(persistence, n) for n in names}

    def limited(save: Any) -> Any:
        async def call(*args: Any, **kwargs: Any) -> Any:
            nonlocal remaining
            if remaining <= 0:
                raise Crash
            remaining -= 1
            return await save(*args, **kwargs)

        return call

    for name in names:
        setattr(persistence, name, limited(originals[name]))
    try:
        yield
    finally:
        for name in names:
            delattr(persistence, name)


@asynccontextmanager
async def _crash_sqlite(scheduler: Scheduler, writes: int) -> AsyncIterator[None]:
    """Refuse the n-th INSERT; an open transaction is then rolled back."""
    connection = scheduler.persistence._db._conn
    remaining = writes

    def authorize(action: int, table: str | None, *_: Any) -> int:
        nonlocal remaining
        if action != sqlite3.SQLITE_INSERT or table not in {"invocations", "schedules"}:
            return sqlite3.SQLITE_OK
        remaining -= 1
        return sqlite3.SQLITE_DENY if remaining < 0 else sqlite3.SQLITE_OK

    connection.set_authorizer(authorize)
    try:
        yield
    finally:
        connection.set_authorizer(None)


@asynccontextmanager
async def _crash_postgres(scheduler: Scheduler, writes: int) -> AsyncIterator[None]:
    """Fail the n-th INSERT inside its transaction."""
    import psycopg

    execute, remaining = psycopg.AsyncCursor.execute, writes

    async def limited(self: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal remaining
        if str(query).lstrip().startswith("INSERT"):
            if remaining <= 0:
                raise Crash
            remaining -= 1
        return await execute(self, query, *args, **kwargs)

    psycopg.AsyncCursor.execute = limited
    try:
        yield
    finally:
        psycopg.AsyncCursor.execute = execute


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def store(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[Store]:
    backends: Callable[[], dict[str, Any]]
    client_context: Any = nullcontext((None, ""))
    if request.param == "redis-live":
        client_context = live_redis_client()
    elif request.param == "redis":
        client_context = nullcontext((fake_redis_client(), "taskflow"))
    async with client_context as (client, prefix):
        if request.param == "memory":
            shared = {"queue": MemoryQueue(), "persistence": MemoryPersistence()}
            backends, crash = lambda: dict(shared), _crash_memory
        elif request.param == "sqlite":
            from taskflow.backends.sqlite import SQLitePersistence, SQLiteQueue

            path = tmp_path / "orphan.sqlite3"
            crash = _crash_sqlite

            def backends() -> dict[str, Any]:
                return {"queue": SQLiteQueue(path), "persistence": SQLitePersistence(path)}

        elif request.param == "postgres":
            from taskflow.backends.postgres import PostgresPersistence, PostgresQueue

            dsn = require_postgres()
            await reset_postgres(dsn)
            crash = _crash_postgres

            def backends() -> dict[str, Any]:
                return {
                    "queue": PostgresQueue(dsn, pool_size=2),
                    "persistence": PostgresPersistence(dsn, pool_size=2),
                }

        else:
            from taskflow.backends.redis import RedisPersistence, RedisQueue

            def backends() -> dict[str, Any]:
                return {
                    "queue": RedisQueue(client=client, prefix=prefix),
                    "persistence": RedisPersistence(client=client, prefix=prefix),
                }

            def crash(_scheduler: Scheduler, commands: int) -> Any:
                return crash_after(client, commands)

        started: list[Scheduler] = []

        async def build(**overrides: Any) -> Scheduler:
            scheduler = await _start(**{**backends(), **overrides})
            started.append(scheduler)
            return scheduler

        yield Store(build, crash)
        for scheduler in started:
            await scheduler.stop(grace=1)


async def _noop() -> None: ...


async def _start(**backends: Any) -> Scheduler:
    """A scheduler whose engine only moves when ticked."""
    config = fast_config(
        builtin_worker=False,
        tick_interval=3600.0,
        misfire_grace_seconds=60.0,
        serialization_allow_all=True,
    )
    scheduler = Scheduler(config=config, **backends)
    scheduler.register(_noop, name="noop")
    await scheduler.start()
    engine = scheduler._engine
    engine._stop.set()
    await asyncio.wait_for(asyncio.shield(engine._task), timeout=10)
    return scheduler


async def _runs(scheduler: Scheduler) -> list[TaskState]:
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=100)
    return [run.status for run in page.items]


async def _tick(scheduler: Scheduler) -> None:
    scheduler._engine._due_next_claim = 0.0
    await scheduler._engine.tick_once(datetime.now(UTC))


async def test_no_crash_leaves_a_run_that_never_fires(store: Store) -> None:
    client_process, survivor = await store.build(), await store.build()
    stored = 0
    for writes in range(20):
        handle = None
        try:
            async with store.crash_at(client_process, writes):
                handle = await client_process.schedule_once(
                    "noop", run_at=datetime.now(UTC) - SECOND
                )
        except Exception as exc:
            assert "Crash" in type(exc).__name__ or "authorized" in str(exc)
        await _tick(survivor)
        runs = await _runs(survivor)
        # Whatever got stored has fired, exactly once.
        assert set(runs) <= {TaskState.QUEUED}, f"stuck after {writes} write(s)"
        assert len(runs) in (stored, stored + 1)
        stored = len(runs)
        assert (await survivor.queue.stats("default")).ready == stored
        assert (await survivor.list_schedules()).total == stored
        if handle is not None:
            assert (await survivor.get_task(handle.id)).status is TaskState.QUEUED
            return
    raise AssertionError("schedule_once never completed")


async def test_both_records_are_stored_as_before(store: Store) -> None:
    scheduler = await store.build()
    run_at = datetime.now(UTC) + timedelta(hours=1)
    handle = await scheduler.schedule_once(
        "noop", run_at=run_at, correlation_id="c-1", tags=("t",), description="d"
    )
    run = await scheduler.get_task(handle.id)
    assert (run.status, run.correlation_id, run.tags) == (TaskState.SCHEDULED, "c-1", ("t",))
    [schedule] = (await scheduler.list_schedules()).items
    assert schedule.options["invocation_id"] == handle.id
    assert abs(schedule.next_run_at - run_at) < SECOND
    assert (schedule.correlation_id, schedule.description) == ("c-1", "d")


async def test_past_one_off_runs_once_with_its_argument_types(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stored by one process, claimed with ``claim_invocation`` and run by another."""
    received: list[Any] = []

    async def record_arguments(*args: Any, **kwargs: Any) -> None:
        received.append((args, kwargs))

    client_process, engine_process = await store.build(), await store.build()
    for scheduler in (client_process, engine_process):
        scheduler.register(record_arguments, name="record")
    args, kwargs = tuple(TYPED_VALUES.values()), dict(TYPED_VALUES)
    handle = await client_process.schedule_once(
        "record", *args, run_at=datetime.now(UTC) - timedelta(days=1), **kwargs
    )

    expected = (describe(args), describe(kwargs))
    run = await engine_process.get_task(handle.id)
    assert (describe(run.args), describe(run.kwargs)) == expected
    [schedule] = (await engine_process.list_schedules()).items
    assert (describe(tuple(schedule.args)), describe(schedule.kwargs)) == expected

    persistence, claimed = engine_process.persistence, []
    claim = persistence.claim_invocation

    async def spy(execution: Any) -> Any:
        claimed.append(execution.invocation_id)
        return await claim(execution)

    monkeypatch.setattr(persistence, "claim_invocation", spy)
    worker = Worker(scheduler=engine_process, queues=("default",), poll_timeout=0.02)
    await worker.start()
    try:
        await _tick(engine_process)
        await _tick(client_process)
        await engine_process.task_handle(handle.id).result(timeout=20)
    finally:
        await worker.stop(grace=2)
    assert [(describe(a), describe(k)) for a, k in received] == [expected]
    assert claimed == [handle.id]
    assert await _runs(client_process) == [TaskState.SUCCEEDED]


# -- custom backends ----------------------------------------------------------------


class _Without(MemoryPersistence):
    """A backend written before ``save_scheduled_invocation`` existed."""

    save_scheduled_invocation = None  # type: ignore[assignment]


class _Overriding(MemoryPersistence):
    """A built-in backend with one save method extended, for example to log."""

    def __init__(self) -> None:
        super().__init__()
        self.saved: list[str] = []

    async def save_schedule(self, record: Any) -> None:
        self.saved.append(record.id)
        await super().save_schedule(record)


@pytest.mark.parametrize("backend", [_Without, _Overriding])
async def test_custom_backend_still_gets_two_saves(backend: type[MemoryPersistence]) -> None:
    persistence = backend()
    scheduler = await _start(queue=MemoryQueue(), persistence=persistence)
    try:
        await scheduler.schedule_once("noop", run_at=datetime.now(UTC) - SECOND)
        if isinstance(persistence, _Overriding):
            assert len(persistence.saved) == 1
        await _tick(scheduler)
        assert await _runs(scheduler) == [TaskState.QUEUED]
    finally:
        await scheduler.stop(grace=1)
