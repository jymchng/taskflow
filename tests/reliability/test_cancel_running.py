"""Cancelling a running task reports whether its attempt was really asked to stop.

Only the process that runs an attempt can stop it. Two schedulers over the same
SQLite file, each with an executor of its own, are two such processes.
"""

import asyncio
import contextlib
import importlib
from datetime import timedelta

from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow._utils import new_id, utcnow
from taskflow.backends import sqlite
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.persistence.models import ExecutionRecord
from taskflow.worker.worker import Worker

cli = importlib.import_module("taskflow.cli.main")


@contextlib.asynccontextmanager
async def process(path, *tasks):
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False),
        queue=sqlite.SQLiteQueue(path),
        persistence=sqlite.SQLitePersistence(path),
        results=sqlite.SQLiteResultStore(path),
        coordination=sqlite.SQLiteCoordination(path),
    )
    for definition in tasks:
        scheduler.register(definition)
    await scheduler.start()
    try:
        yield scheduler
    finally:
        await scheduler.stop(grace=0)


@contextlib.asynccontextmanager
async def running_worker(scheduler):
    worker = Worker(scheduler=scheduler, lease_seconds=30, poll_timeout=0.02)
    await worker.start()
    try:
        yield worker
    finally:
        await worker.stop(grace=0)


async def test_only_the_process_that_runs_the_task_can_cancel_it(tmp_path):
    started, release = asyncio.Event(), asyncio.Event()

    @task(name="cancel.body")
    async def body() -> str:
        started.set()
        await release.wait()
        return "done"

    path = tmp_path / "shared.sqlite3"
    async with process(path, body) as owner, process(path, body) as other, running_worker(owner):
        first = await other.enqueue(body)
        await asyncio.wait_for(started.wait(), 20)
        assert await first.cancel() is False
        release.set()
        assert await first.result(timeout=20) == "done"

        started.clear()
        release.clear()
        second = await other.enqueue(body)
        await asyncio.wait_for(started.wait(), 20)
        assert await owner.task_handle(second.id).cancel() is True
        assert await second.wait(timeout=20) is TaskState.CANCELLED


async def test_a_task_waiting_for_a_slot_is_cancelled_from_any_process(tmp_path):
    starts, started, release = [], asyncio.Event(), asyncio.Event()

    @task(name="cancel.waits", max_concurrency=1)
    async def body(name: str) -> None:
        starts.append(name)
        started.set()
        await release.wait()

    path = tmp_path / "shared.sqlite3"
    async with process(path, body) as owner, process(path, body) as other, running_worker(owner):
        first = await other.enqueue(body, "first")
        await asyncio.wait_for(started.wait(), 20)
        second = await other.enqueue(body, "second")
        async with asyncio.timeout(20):
            while await second.status() is not TaskState.CLAIMED:
                await asyncio.sleep(0.02)
        cancelled = await second.cancel()
        release.set()
        assert await first.wait(timeout=20) is TaskState.SUCCEEDED
        async with asyncio.timeout(20):  # well before its lease of 30 seconds ends
            while (await other.queue.stats("default")).depth:
                await asyncio.sleep(0.02)
        assert (cancelled, await second.status()) == (True, TaskState.CANCELLED)
        assert starts == ["first"]
        history = await other.persistence.get_execution_history(second.id)
        assert [attempt.status for attempt in history.items] == [ExecutionStatus.FAILED]


async def test_an_attempt_that_is_finishing_is_not_cancelled(tmp_path):
    finishing, release = asyncio.Event(), asyncio.Event()

    @task(name="cancel.finishing")
    async def body() -> str:
        return "done"

    path = tmp_path / "shared.sqlite3"
    async with process(path, body) as scheduler, running_worker(scheduler) as worker:
        finalize = worker._finalize

        async def slow_finalize(*args):
            finishing.set()
            await release.wait()
            await finalize(*args)

        worker._finalize = slow_finalize
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(finishing.wait(), 20)
        status, cancelled = await handle.status(), await handle.cancel()
        release.set()
        assert (status, cancelled) == (TaskState.RUNNING, False)
        assert await handle.result(timeout=20) == "done"


async def test_a_late_attempt_can_be_cancelled(tmp_path):
    started = asyncio.Event()

    @task(name="cancel.late")
    async def body() -> None:
        started.set()
        await asyncio.Event().wait()

    path = tmp_path / "shared.sqlite3"
    async with process(path, body) as scheduler:
        handle = await scheduler.enqueue(body)
        for attempt in range(1, 8):
            await scheduler.persistence.start_execution(
                ExecutionRecord(
                    id=new_id("exe"),
                    invocation_id=handle.id,
                    attempt=attempt,
                    status=ExecutionStatus.FAILED,
                    started_at=utcnow() - timedelta(hours=1),
                )
            )
        async with running_worker(scheduler):
            await asyncio.wait_for(started.wait(), 20)
            assert await handle.cancel() is True
            assert await handle.wait(timeout=20) is TaskState.CANCELLED


async def test_cli_says_that_a_running_task_was_not_cancelled(tmp_path, capsys):
    started, release = asyncio.Event(), asyncio.Event()

    @task(name="cancel.cli")
    async def body() -> None:
        started.set()
        await release.wait()

    path, config = tmp_path / "shared.sqlite3", tmp_path / "taskflow.toml"
    config.write_text(f'[scheduler]\nbackend = "sqlite"\nsqlite_path = "{path}"\n')
    async with process(path, body) as owner, running_worker(owner):
        handle = await owner.enqueue(body)
        await asyncio.wait_for(started.wait(), 20)
        command = ["--config", str(config), "task", "cancel", handle.id]
        code = await asyncio.to_thread(cli.main, command)
        running = capsys.readouterr()
        release.set()
        await handle.wait(timeout=20)
        finished_code = await asyncio.to_thread(cli.main, command)
        finished = capsys.readouterr()
    assert (code, finished_code) == (1, 1)
    assert "cancelled=False" in running.out
    assert "is running" in running.err
    assert "hint: only the process that runs a task can stop it" in running.err
    assert "is already succeeded" in finished.err
