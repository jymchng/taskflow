"""``Worker.stop`` returns only when claiming and saving have ended (#388)."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler
from taskflow.core.states import ExecutionStatus, TaskState, WorkerState
from taskflow.worker.worker import Worker

HANG = 30.0


class Gate:
    """Replaces an async method: each call reports itself, then waits to go on."""

    def __init__(self, target: Any, name: str, monkeypatch: pytest.MonkeyPatch) -> None:
        self._original: Callable[..., Any] = getattr(target, name)
        self.entered = asyncio.Event()
        self.opened = asyncio.Event()
        self.calls = 0
        monkeypatch.setattr(target, name, self)

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        self.entered.set()
        await self.opened.wait()
        return await self._original(*args, **kwargs)


@pytest.fixture
async def scheduler() -> AsyncIterator[Scheduler]:
    # Without the engine, ``enqueue`` puts the message on the queue directly.
    scheduler = Scheduler(config=fast_config(builtin_worker=False, engine_enabled=False))

    @scheduler.task(name="answer")
    async def answer() -> int:
        return 42

    await scheduler.start()
    yield scheduler
    await scheduler.stop(grace=1.0)


@pytest.fixture
def worker(scheduler: Scheduler) -> Worker:
    return Worker(scheduler=scheduler, concurrency=2, lease_seconds=60.0, poll_timeout=0.02)


def _short_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    # ``taskflow.worker`` is also a decorator, so a dotted path would miss the module.
    monkeypatch.setattr(sys.modules[Worker.__module__], "_ABANDON_TIMEOUT", 0.05)


async def _settle() -> None:
    """Let everything that is ready run; the gates hold the rest."""
    for _ in range(50):
        await asyncio.sleep(0)


async def test_stop_waits_for_a_claim_in_progress(
    scheduler: Scheduler, worker: Worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    claim = Gate(scheduler.queue, "dequeue", monkeypatch)
    await worker.start()
    await asyncio.wait_for(claim.entered.wait(), HANG)
    handle = await scheduler.enqueue("answer")

    stopping = asyncio.create_task(worker.stop(grace=0))
    await _settle()
    assert not stopping.done(), "stop() returned while the worker could still claim"

    claim.opened.set()
    await asyncio.wait_for(stopping, HANG)
    assert claim.calls == 1
    assert worker.state is WorkerState.STOPPED
    # The message it claimed meanwhile is back, not held until the lease ends.
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=0, lease_seconds=60.0)
    assert claimed is not None and claimed.message.invocation_id == handle.id


async def test_stop_ends_although_a_claim_hangs_and_the_worker_can_restart(
    scheduler: Scheduler, monkeypatch: pytest.MonkeyPatch
) -> None:
    _short_bound(monkeypatch)
    worker = Worker(scheduler=scheduler, concurrency=1, lease_seconds=60.0, poll_timeout=0.02)
    claim = Gate(scheduler.queue, "dequeue", monkeypatch)
    await worker.start()
    await asyncio.wait_for(claim.entered.wait(), HANG)
    await asyncio.wait_for(worker.stop(grace=0), HANG)

    claim.opened.set()
    await _settle()
    assert claim.calls == 1
    handle = await scheduler.enqueue("answer")
    assert (await scheduler.queue.stats("default")).ready == 1

    # The cancelled claim gave its place back: concurrency is 1 here.
    await worker.start()
    assert await handle.result(timeout=HANG) == 42
    await worker.stop(grace=HANG)


async def test_stop_lets_a_result_that_is_being_saved_finish(
    scheduler: Scheduler, worker: Worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    save = Gate(scheduler.results, "save_result", monkeypatch)
    await worker.start()
    handle = await scheduler.enqueue("answer")
    await asyncio.wait_for(save.entered.wait(), HANG)

    stopping = asyncio.create_task(worker.stop(grace=0))
    # Open the gate only after the grace period is over.
    await asyncio.wait({stopping}, timeout=0.2)
    save.opened.set()
    await asyncio.wait_for(stopping, HANG)

    record = await scheduler.persistence.get_invocation(handle.id)
    assert record is not None and record.status is TaskState.SUCCEEDED
    assert await handle.result(timeout=1.0) == 42
    executions = await scheduler.persistence.get_execution_history(handle.id)
    assert [e.status for e in executions.items] == [ExecutionStatus.SUCCEEDED]
    stats = await scheduler.queue.stats("default")
    assert (stats.ready, stats.in_flight) == (0, 0)


async def test_stop_ends_although_a_result_is_never_saved(
    scheduler: Scheduler, worker: Worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    _short_bound(monkeypatch)
    save = Gate(scheduler.results, "save_result", monkeypatch)
    await worker.start()
    await scheduler.enqueue("answer")
    await asyncio.wait_for(save.entered.wait(), HANG)
    await asyncio.wait_for(worker.stop(grace=0), HANG)
    assert worker.state is WorkerState.STOPPED
    assert not worker._active
