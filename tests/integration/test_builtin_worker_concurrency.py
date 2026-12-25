"""The built-in worker runs as many tasks as its concurrency settings allow."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import task
from taskflow.execution.asyncio_executor import AsyncioExecutor
from taskflow.scheduler.scheduler import Scheduler

#: Enough completions for the adaptive limit (one step per 50 tasks) to go 2 -> 4.
TASKS = 160


async def _peak(executor: AsyncioExecutor | None = None, **config: Any) -> tuple[int, int]:
    """Run a burst on a real scheduler: (most tasks running at once, final limit)."""
    running = peak = finished = 0
    done = asyncio.Event()

    @task(name="burst")
    async def burst() -> None:
        nonlocal running, peak, finished
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.005)
        running -= 1
        finished += 1
        if finished == TASKS:
            done.set()

    scheduler = Scheduler(
        config=fast_config(worker_target_latency=5.0, **config), executor=executor
    )
    scheduler.register(burst)
    await scheduler.start()
    try:
        for _ in range(TASKS):
            await scheduler.enqueue(burst)
        await asyncio.wait_for(done.wait(), timeout=60)
        return peak, scheduler.builtin_worker.concurrency
    finally:
        await scheduler.stop(grace=2)


async def test_adaptive_worker_reaches_and_respects_its_maximum() -> None:
    peak, limit = await _peak(
        worker_adaptive_concurrency=True, worker_concurrency=2, worker_max_concurrency=4
    )
    assert limit == 4
    assert peak == 4


async def test_maximum_below_the_starting_concurrency_wins() -> None:
    peak, _ = await _peak(
        worker_adaptive_concurrency=True, worker_concurrency=8, worker_max_concurrency=3
    )
    assert peak == 3


async def test_fixed_concurrency_ignores_the_adaptive_maximum() -> None:
    peak, limit = await _peak(worker_concurrency=3, worker_max_concurrency=4)
    assert (peak, limit) == (3, 3)


async def test_supplied_executor_keeps_its_own_limit() -> None:
    executor = AsyncioExecutor(concurrency=2)
    peak, _ = await _peak(
        executor,
        worker_adaptive_concurrency=True,
        worker_concurrency=2,
        worker_max_concurrency=4,
    )
    assert peak == 2


@pytest.mark.parametrize(
    ("adaptive", "start", "maximum", "expected"),
    [(False, 10, 64, 10), (True, 10, 64, 64), (True, 10, 4, 10)],
)
def test_executor_concurrency_rule(adaptive, start, maximum, expected) -> None:
    config = fast_config(
        worker_adaptive_concurrency=adaptive,
        worker_concurrency=start,
        worker_max_concurrency=maximum,
    )
    assert config.executor_concurrency() == expected
