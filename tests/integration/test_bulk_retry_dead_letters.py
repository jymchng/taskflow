"""``bulk_retry_dead_letters``: one bad entry never stops the rest (#313).

No worker runs, so tests decide when a run fails: ``_fail`` stores what a
worker stores for a run that used up its retries.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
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
from taskflow._utils import new_id, utcnow
from taskflow.core.states import TaskState
from taskflow.exceptions import ConfigurationError, QueueError
from taskflow.persistence.models import DeadLetterRecord


async def _noop(value: int = 0) -> int:
    return value


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def scheduler(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[Scheduler]:
    config = fast_config(builtin_worker=False, engine_enabled=False)
    if request.param == "memory":
        built = Scheduler(config=config)
    elif request.param == "sqlite":
        from taskflow.backends.sqlite import SQLitePersistence, SQLiteQueue

        path = tmp_path / "bulk.sqlite3"
        built = Scheduler(
            config=config, queue=SQLiteQueue(path), persistence=SQLitePersistence(path)
        )
    elif request.param == "postgres":
        from taskflow.backends.postgres import PostgresPersistence, PostgresQueue

        dsn = require_postgres()
        await reset_postgres(dsn)
        built = Scheduler(
            config=config,
            queue=PostgresQueue(dsn, pool_size=2),
            persistence=PostgresPersistence(dsn, pool_size=2),
        )
    else:
        from taskflow.backends.redis import RedisPersistence, RedisQueue

        if request.param == "redis":
            client, prefix = fake_redis_client(), "taskflow"
            built = Scheduler(
                config=config,
                queue=RedisQueue(client=client, prefix=prefix),
                persistence=RedisPersistence(client=client, prefix=prefix),
            )
        else:
            async with live_redis_client() as (client, prefix):
                built = Scheduler(
                    config=config,
                    queue=RedisQueue(client=client, prefix=prefix),
                    persistence=RedisPersistence(client=client, prefix=prefix),
                )
                built.register(_noop, name="noop")
                await built.start()
                yield built
                await built.stop(grace=1)
            return
    built.register(_noop, name="noop")
    await built.start()
    yield built
    await built.stop(grace=1)


async def _fail(scheduler: Scheduler, run_id: str) -> str:
    """Fail the queued run and dead-letter it; returns the dead letter's id."""
    failed = await scheduler.persistence.transition_invocation(
        run_id,
        to_status=TaskState.FAILED,
        expected_from=frozenset({TaskState.QUEUED}),
        last_error="ValueError: no",
        finished_at=utcnow(),
        attempts=1,
    )
    assert failed is not None
    letter = DeadLetterRecord(
        id=new_id("dlq"),
        invocation_id=run_id,
        task_name="noop",
        queue="default",
        error="ValueError: no",
        exc_type="ValueError",
        attempts=1,
        created_at=utcnow(),
    )
    await scheduler.persistence.save_dead_letter(letter)
    return letter.id


async def _failed_run(scheduler: Scheduler) -> tuple[str, str]:
    handle = await scheduler.enqueue("noop")
    return handle.id, await _fail(scheduler, handle.id)


async def _status(scheduler: Scheduler, run_id: str) -> TaskState:
    return (await scheduler.get_task(run_id)).status


async def _retries(scheduler: Scheduler, run_id: str) -> int:
    page = await scheduler.list_audit(limit=100)
    return sum(r.action == "task.retry" and r.target_id == run_id for r in page.items)


async def test_run_failed_again_after_a_dead_letter_retry(scheduler: Scheduler) -> None:
    """The reported case: one resolved and one open dead letter for one run."""
    other, other_letter = await _failed_run(scheduler)
    run, first = await _failed_run(scheduler)
    await scheduler.retry_dead_letter(first)
    second = await _fail(scheduler, run)

    outcome = await scheduler.bulk_retry_dead_letters()
    assert sorted(outcome) == sorted([second, other_letter])
    assert outcome.failed == {}
    assert await _retries(scheduler, run) == 2  # the single retry and the bulk one
    assert await _status(scheduler, other) is TaskState.QUEUED


async def test_run_with_several_open_dead_letters_is_retried_once(scheduler: Scheduler) -> None:
    run, first = await _failed_run(scheduler)
    await scheduler.retry_task(run)  # leaves its dead letter open
    second = await _fail(scheduler, run)

    outcome = await scheduler.bulk_retry_dead_letters()
    assert outcome == [second]
    assert outcome.failed == {}
    assert await _retries(scheduler, run) == 2
    for letter in (first, second):
        assert (await scheduler.get_dead_letter(letter)).resolved
    assert await scheduler.bulk_retry_dead_letters() == []


async def test_retried_run_that_has_not_finished_is_left_alone(scheduler: Scheduler) -> None:
    run, _letter = await _failed_run(scheduler)
    assert len(await scheduler.bulk_retry_dead_letters()) == 1
    outcome = await scheduler.bulk_retry_dead_letters()
    assert (list(outcome), outcome.failed) == ([], {})
    assert await _retries(scheduler, run) == 1


async def test_entries_that_cannot_be_retried_are_reported(scheduler: Scheduler) -> None:
    good, good_letter = await _failed_run(scheduler)
    finished, finished_letter = await _failed_run(scheduler)
    await scheduler.retry_task(finished)  # no longer failed, its dead letter still open
    gone = DeadLetterRecord(
        id=new_id("dlq"),
        invocation_id="inv_gone",
        task_name="noop",
        queue="default",
        error="",
        exc_type="ValueError",
        attempts=1,
        created_at=utcnow(),
    )
    await scheduler.persistence.save_dead_letter(gone)

    # Neither of them uses up the limit.
    outcome = await scheduler.bulk_retry_dead_letters(limit=1)
    assert outcome == [good_letter]
    assert await _status(scheduler, good) is TaskState.QUEUED
    assert set(outcome.failed) == {finished_letter, gone.id}
    assert "queued" in outcome.failed[finished_letter]
    assert "inv_gone" in outcome.failed[gone.id]
    assert not (await scheduler.get_dead_letter(gone.id)).resolved


async def test_enqueue_failure_leaves_the_run_retryable(
    scheduler: Scheduler, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = dict([await _failed_run(scheduler) for _ in range(3)])
    bad = list(runs)[1]
    enqueue = scheduler.dispatcher.enqueue_message

    async def refuse_one(message: Any) -> None:
        if message.invocation_id == bad:
            raise QueueError("queue is down")
        await enqueue(message)

    monkeypatch.setattr(scheduler.dispatcher, "enqueue_message", refuse_one)
    outcome = await scheduler.bulk_retry_dead_letters()
    assert sorted(outcome) == sorted(letter for run, letter in runs.items() if run != bad)
    assert outcome.failed == {runs[bad]: "QueueError: queue is down"}
    record = await scheduler.get_task(bad)
    assert (record.status, record.attempts) == (TaskState.FAILED, 1)
    assert record.finished_at is not None

    monkeypatch.undo()
    assert await scheduler.bulk_retry_dead_letters() == [runs[bad]]


async def test_limit_counts_runs_and_skips_resolved_letters(scheduler: Scheduler) -> None:
    oldest, _ = await _failed_run(scheduler)
    middle, _ = await _failed_run(scheduler)
    newest, _ = await _failed_run(scheduler)
    assert len(await scheduler.bulk_retry_dead_letters(limit=2)) == 2
    assert await _status(scheduler, oldest) is TaskState.FAILED
    # The two newest dead letters are resolved now and must not fill the limit.
    assert len(await scheduler.bulk_retry_dead_letters(limit=2)) == 1
    assert {await _status(scheduler, run) for run in (oldest, middle, newest)} == {TaskState.QUEUED}


async def test_concurrent_bulk_retries_retry_each_run_once(scheduler: Scheduler) -> None:
    runs = [(await _failed_run(scheduler))[0] for _ in range(4)]
    outcomes = await asyncio.gather(*(scheduler.bulk_retry_dead_letters() for _ in range(3)))
    assert sum(len(outcome) for outcome in outcomes) == len(runs)
    for run in runs:
        assert await _retries(scheduler, run) == 1


async def test_single_retry_still_raises(scheduler: Scheduler) -> None:
    run, letter = await _failed_run(scheduler)
    await scheduler.retry_task(run)
    with pytest.raises(ConfigurationError, match="queued"):
        await scheduler.retry_dead_letter(letter)
