"""``handle.result()`` between a task's failed status and its stored error."""

import asyncio
import time

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.exceptions import TaskCancelledError, TaskExecutionError, TaskTimeoutError


@task(name="grace.fail")
async def fail() -> None:
    raise ValueError("boom")


@task(name="grace.slow", timeout=0.05)
async def slow() -> None:
    await asyncio.sleep(5)


def _scheduler() -> Scheduler:
    scheduler = Scheduler(config=fast_config())
    for definition in (fail, slow):
        scheduler.register(definition)
    return scheduler


def _results_after(scheduler, monkeypatch, delay: float | None) -> None:
    """Store results *delay* seconds late, or never when it is ``None``."""
    save = scheduler.results.save_result

    async def late(record):
        if delay is not None:
            await asyncio.sleep(delay)
            await save(record)

    monkeypatch.setattr(scheduler.results, "save_result", late)


async def test_error_details_stored_after_the_status_are_returned(monkeypatch):
    async with Sandbox(scheduler=_scheduler()) as sandbox:
        _results_after(sandbox.scheduler, monkeypatch, 0.3)
        handle = await sandbox.scheduler.enqueue(fail)
        with pytest.raises(TaskExecutionError, match="boom") as caught:
            await handle.result(timeout=10)
        assert caught.value.exc_type_name == "ValueError"
        assert "boom" in caught.value.traceback


async def test_timeout_without_a_stored_error_is_still_a_timeout(monkeypatch):
    async with Sandbox(scheduler=_scheduler()) as sandbox:
        _results_after(sandbox.scheduler, monkeypatch, None)
        handle = await sandbox.scheduler.enqueue(slow)
        with pytest.raises(TaskTimeoutError):
            await handle.result(timeout=10)


async def test_task_cancelled_before_it_started_is_reported_at_once():
    async with Sandbox(scheduler=_scheduler()) as sandbox:
        handle = await sandbox.scheduler.enqueue(fail, delay=60)
        assert await handle.cancel()
        started = time.monotonic()
        with pytest.raises(TaskCancelledError):
            await handle.result(timeout=10)
        assert time.monotonic() - started < 0.9
