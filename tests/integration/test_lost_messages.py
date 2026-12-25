"""Queued tasks whose message is gone: ``diagnostics`` lists them, ``retry_task``
gives them a new one (#422)."""

from __future__ import annotations

import asyncio
import importlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import timedelta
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

from taskflow import Scheduler
from taskflow._utils import utcnow
from taskflow.backends.memory import MemoryQueue
from taskflow.backends.sqlite import SQLitePersistence, SQLiteQueue
from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import TaskState
from taskflow.exceptions import ConfigurationError, UnsupportedCapabilityError
from taskflow.scheduler import lost_messages
from taskflow.worker.worker import Worker

runs: list[str] = []


async def _record(run: str = "") -> str:
    runs.append(run)
    return run


@pytest.fixture(autouse=True)
def _fast_second_look(monkeypatch: pytest.MonkeyPatch) -> None:
    runs.clear()
    monkeypatch.setattr(lost_messages, "SECOND_LOOK_SECONDS", 0.05)


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def build(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[Callable[[], Awaitable[Scheduler]]]:
    """Starts schedulers that share one store. No engine: nothing is relayed."""
    built: list[Scheduler] = []

    async def start(make: Callable[[], dict[str, Any]]) -> Scheduler:
        scheduler = Scheduler(
            config=fast_config(builtin_worker=False, engine_enabled=False), **make()
        )
        scheduler.register(_record, name="record")
        await scheduler.start()
        built.append(scheduler)
        return scheduler

    make: Callable[[], dict[str, Any]]
    if request.param == "memory":
        first = Scheduler(config=fast_config())
        shared = {
            "queue": first.queue,
            "persistence": first.persistence,
            "coordination": first.coordination,
        }
        yield lambda: start(lambda: shared)
    elif request.param == "sqlite":
        from taskflow.backends.sqlite import SQLiteCoordination

        path = tmp_path / "lost.sqlite3"

        def make() -> dict[str, Any]:
            return {
                "queue": SQLiteQueue(path),
                "persistence": SQLitePersistence(path),
                "coordination": SQLiteCoordination(path),
            }

        yield lambda: start(make)
    elif request.param == "postgres":
        from taskflow.backends.postgres import (
            PostgresCoordination,
            PostgresPersistence,
            PostgresQueue,
        )

        dsn = require_postgres()
        await reset_postgres(dsn)

        def make() -> dict[str, Any]:
            return {
                "queue": PostgresQueue(dsn, pool_size=2),
                "persistence": PostgresPersistence(dsn, pool_size=2),
                "coordination": PostgresCoordination(dsn, pool_size=2),
            }

        yield lambda: start(make)
    else:
        from taskflow.backends.redis import RedisCoordination, RedisPersistence, RedisQueue

        def redis_stack(client: Any, prefix: str) -> dict[str, Any]:
            return {
                "queue": RedisQueue(client=client, prefix=prefix),
                "persistence": RedisPersistence(client=client, prefix=prefix),
                "coordination": RedisCoordination(client=client, prefix=prefix),
            }

        if request.param == "redis":
            client = fake_redis_client()
            yield lambda: start(lambda: redis_stack(client, "taskflow"))
        else:
            async with live_redis_client() as (client, prefix):
                yield lambda: start(lambda: redis_stack(client, prefix))
                for scheduler in built:
                    await scheduler.stop(grace=1)
            return
    for scheduler in built:
        await scheduler.stop(grace=1)


def _queued(run_id: str, *, age: float = 3600.0, **fields: Any) -> TaskInvocation:
    return TaskInvocation(
        id=run_id,
        task_name="record",
        args=(run_id,),
        status=TaskState.QUEUED,
        created_at=utcnow() - timedelta(seconds=age),
        **fields,
    )


async def _save(
    scheduler: Scheduler, run_id: str, *, delay: float | None = None, **fields: Any
) -> None:
    """A queued run with its message in the queue."""
    invocation = _queued(run_id, **fields)
    await scheduler.persistence.save_invocation(invocation)
    await scheduler.queue.enqueue(scheduler._build_message(invocation, delay))


async def _lost(scheduler: Scheduler) -> list[str]:
    report = (await scheduler.diagnostics())["queued_without_message"]
    assert report["status"] == "checked", report
    return [task["invocation_id"] for task in report["tasks"]]


async def _work_until_idle(scheduler: Scheduler) -> None:
    worker = Worker(scheduler=scheduler, concurrency=2, poll_timeout=0.05)
    await worker.start()
    try:
        async with asyncio.timeout(30):
            while (await scheduler.queue.depths(["default"]))["default"]:
                await asyncio.sleep(0.02)
    finally:
        await worker.stop(grace=5)


async def test_diagnostics_lists_only_tasks_without_a_message(build) -> None:
    scheduler = await build()
    await _save(scheduler, "in-flight")
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=1)
    assert claimed is not None
    await _save(scheduler, "ready")
    await _save(scheduler, "urgent", priority=7)
    await _save(scheduler, "delayed", delay=3600)
    for run_id in ("relaying", "outbox"):
        invocation = _queued(run_id)
        await scheduler.persistence.save_invocation(
            invocation, dispatch=scheduler._build_message(invocation, None)
        )
        if run_id == "relaying":
            taken = await scheduler.persistence.consume_outbox(claimed_by="r", lease_seconds=30)
            assert len(taken) == 1
    await scheduler.persistence.save_invocation(_queued("being-dispatched", age=1))
    await scheduler.persistence.save_invocation(
        _queued("cancelled").copy_with(status=TaskState.CANCELLED)
    )
    assert await _lost(scheduler) == []

    await scheduler.persistence.save_invocation(_queued("lost-new", queue="other", age=60))
    await scheduler.persistence.save_invocation(_queued("lost-old"))
    report = (await scheduler.diagnostics())["queued_without_message"]
    assert [task["invocation_id"] for task in report["tasks"]] == ["lost-old", "lost-new"]
    assert report["queues"] == ["default", "other"]
    assert "looked up 6 queued tasks older than 30s" in report["detail"]


async def test_a_message_on_its_way_is_not_reported(build, monkeypatch) -> None:
    """The first look finds none of these; what follows shows they are fine."""
    scheduler = await build()
    for run_id in ("arrives", "retried", "lost"):
        await scheduler.persistence.save_invocation(_queued(run_id))
    find = scheduler.queue.find_messages
    looks = 0

    async def find_messages(queue: str, ids: list[str]) -> set[str]:
        nonlocal looks
        looks += 1
        found = await find(queue, ids)
        if looks == 1:
            message = scheduler._build_message(_queued("arrives"), None)
            await scheduler.queue.enqueue(message)
        elif looks == 2:  # ran, failed and was queued again since
            await scheduler.persistence.save_invocation(_queued("retried", attempts=1))
        return found

    monkeypatch.setattr(scheduler.queue, "find_messages", find_messages)
    assert await _lost(scheduler) == ["lost"]
    assert looks == 2


async def test_messages_are_found_in_a_long_queue(build, monkeypatch) -> None:
    from taskflow.backends import redis

    monkeypatch.setattr(redis, "_LOOKUP_BATCH", 10)
    scheduler = await build()
    for number in range(35):
        await _save(scheduler, f"ready-{number}")
        await _save(scheduler, f"delayed-{number}", delay=3600)
        invocation = _queued(f"outbox-{number}")
        await scheduler.persistence.save_invocation(
            invocation, dispatch=scheduler._build_message(invocation, None)
        )
    assert await _lost(scheduler) == []


async def test_limits_are_reported(build, monkeypatch) -> None:
    scheduler = await build()
    for number in range(4):
        await scheduler.persistence.save_invocation(_queued(f"lost-{number}", age=1000 - number))
    monkeypatch.setattr(lost_messages, "REPORT_LIMIT", 3)
    report = (await scheduler.diagnostics())["queued_without_message"]
    assert report["status"] == "partly checked"
    assert [t["invocation_id"] for t in report["tasks"]] == ["lost-0", "lost-1", "lost-2"]


async def test_two_people_requeue_a_lost_task_once(build) -> None:
    one, two = await build(), await build()
    await one.persistence.save_invocation(_queued("lost"))
    outcomes = await asyncio.gather(
        one.retry_task("lost", actor="ann"),
        two.retry_task("lost", actor="ben"),
        return_exceptions=True,
    )
    refused = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
    assert len(refused) == 1 and isinstance(refused[0], ConfigurationError), outcomes
    assert await one.queue.depths(["default"]) == {"default": 1}
    with pytest.raises(ConfigurationError, match="message is not lost"):
        await two.retry_task("lost")
    assert (await one.list_audit(action="task.retry")).total == 1

    await _work_until_idle(one)
    assert runs == ["lost"]
    assert (await one.get_task("lost")).status is TaskState.SUCCEEDED


async def test_a_late_message_does_not_run_the_task_again(build) -> None:
    scheduler = await build()
    lost = _queued("lost")
    late = scheduler._build_message(lost, None)
    await scheduler.persistence.save_invocation(lost)
    await scheduler.retry_task("lost")
    await scheduler.queue.enqueue(late)
    assert await scheduler.queue.depths(["default"]) == {"default": 2}
    await _work_until_idle(scheduler)
    assert runs == ["lost"]


async def test_requeue_keeps_used_attempts_and_the_retry_time(build) -> None:
    scheduler = await build()
    due = utcnow() + timedelta(hours=1)
    await scheduler.persistence.save_invocation(
        _queued("waiting", attempts=2, max_attempts=5, next_retry_at=due)
    )
    await scheduler.persistence.save_invocation(_queued("used-up", attempts=3, max_attempts=3))
    await scheduler.retry_task("waiting")
    await scheduler.retry_task("used-up")
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=1)
    assert claimed is not None
    assert (claimed.message.invocation_id, claimed.message.attempt) == ("used-up", 2)
    assert (await scheduler.queue.stats("default")).delayed == 1


async def test_a_new_task_is_not_requeued(build) -> None:
    scheduler = await build()
    await scheduler.persistence.save_invocation(_queued("new", age=1))
    with pytest.raises(ConfigurationError, match="too new to tell"):
        await scheduler.retry_task("new")
    assert await scheduler.queue.depths(["default"]) == {"default": 0}


class _ThirdPartyQueue(MemoryQueue):
    def capabilities(self) -> Any:
        capabilities = super().capabilities()
        return replace(capabilities, message_lookup=False)

    find_messages = None  # type: ignore[assignment]


@pytest.mark.parametrize("case", ["third-party queue", "queue of one process"])
async def test_says_when_it_cannot_check(tmp_path: Path, case: str) -> None:
    stack: dict[str, Any]
    if case == "third-party queue":
        stack, reason = {"queue": _ThirdPartyQueue()}, "message_lookup"
    else:
        # Another process may hold the message in its own memory.
        store = SQLitePersistence(tmp_path / "store.sqlite3")
        stack, reason = {"queue": MemoryQueue(), "persistence": store}, "messages of this process"
    scheduler = Scheduler(config=fast_config(builtin_worker=False, engine_enabled=False), **stack)
    scheduler.register(_record, name="record")
    await scheduler.start()
    try:
        await scheduler.persistence.save_invocation(_queued("lost"))
        report = (await scheduler.diagnostics())["queued_without_message"]
        assert report["status"] == "cannot check"
        assert reason in report["detail"]
        assert report["tasks"] == []
        with pytest.raises(UnsupportedCapabilityError, match=reason):
            await scheduler.retry_task("lost")
    finally:
        await scheduler.stop(grace=1)


def test_cli_finds_and_requeues(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main = importlib.import_module("taskflow.cli.main").main
    path = tmp_path / "cli.sqlite3"
    config = tmp_path / "taskflow.toml"
    config.write_text(f'[scheduler]\nbackend = "sqlite"\nsqlite_path = "{path}"\n')

    async def lose() -> None:
        store = SQLitePersistence(path)
        await store.connect()
        await store.save_invocation(_queued("lost"))
        await store.close()

    asyncio.run(lose())

    def cli(*argv: str) -> tuple[int, str]:
        code = main(["--config", str(config), *argv])
        return code, capsys.readouterr().out

    def lost() -> list[str]:
        code, out = cli("diagnose", "--json")
        assert code == 0
        tasks = json.loads(out)["queued_without_message"]["tasks"]
        return [task["invocation_id"] for task in tasks]

    assert lost() == ["lost"]
    assert cli("task", "retry", "lost") == (0, "task_id=lost  requeued=True\n")
    assert lost() == []
    assert cli("task", "retry", "lost") == (1, "")
