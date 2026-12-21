"""Worker-level tests for adaptive concurrency, pool metrics and scale-down."""

import asyncio

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.config.settings import AdaptiveConcurrencyConfig


def _adaptive(**overrides) -> AdaptiveConcurrencyConfig:
    base = dict(
        enabled=True,
        min_concurrency=1,
        max_concurrency=4,
        target_latency=10.0,
        sample_window=2,
    )
    base.update(overrides)
    return AdaptiveConcurrencyConfig(**base)


async def _until(predicate, timeout: float = 10.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not met")
        await asyncio.sleep(0.005)


async def test_pool_metrics_report_pool_state() -> None:
    scheduler = Scheduler(config=fast_config(builtin_worker=False))

    @task(name="adaptive.work")
    async def work(n: int) -> int:
        return n * 2

    scheduler.register(work)
    async with Sandbox(scheduler=scheduler, concurrency=3, adaptive=_adaptive()) as sandbox:
        handle = await scheduler.enqueue(work, 21)
        assert await handle.result(timeout=10) == 42
        worker = sandbox.worker
        assert worker is not None
        await _until(lambda: worker.counts["succeeded"] == 1)
        metrics = await worker.pool_metrics()

    assert metrics["worker_id"] == worker.id
    assert metrics["state"] == "running"
    assert metrics["concurrency"] == 3
    assert metrics["claimed"] == 1
    assert metrics["executed"] == 1
    assert metrics["failed"] == 0
    assert metrics["queue_depth"] == 0
    assert metrics["queue_depths"] == {"default": 0}
    assert metrics["p95_latency_ms"] is not None
    assert metrics["adaptive"]["enabled"] is True
    assert metrics["adaptive"]["min_concurrency"] == 1
    assert metrics["adaptive"]["max_concurrency"] == 4


async def test_worker_backs_off_when_latency_exceeds_target() -> None:
    scheduler = Scheduler(config=fast_config(builtin_worker=False))

    @task(name="adaptive.slow")
    async def slow(n: int) -> int:
        await asyncio.sleep(0.005)
        return n

    scheduler.register(slow)
    adaptive = _adaptive(target_latency=1e-9)
    async with Sandbox(scheduler=scheduler, concurrency=4, adaptive=adaptive) as sandbox:
        handles = [await scheduler.enqueue(slow, i) for i in range(12)]
        for handle in handles:
            await handle.result(timeout=10)
        worker = sandbox.worker
        assert worker is not None
        await _until(lambda: worker.concurrency == 1)
        assert worker.concurrency == 1
        assert worker._adaptive.snapshot()["decreases"] >= 2


async def test_scale_down_drains_without_losing_claims() -> None:
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    gates = [asyncio.Event() for _ in range(8)]
    started: list[int] = []

    @task(name="adaptive.block")
    async def block(n: int) -> int:
        started.append(n)
        await gates[n].wait()
        return n

    scheduler.register(block)
    async with Sandbox(
        scheduler=scheduler,
        concurrency=4,
        adaptive=_adaptive(enabled=False),
        lease_seconds=10.0,
    ) as sandbox:
        handles = [await scheduler.enqueue(block, i) for i in range(8)]
        await _until(lambda: len(started) == 4)
        worker = sandbox.worker
        assert worker is not None

        worker.set_concurrency_limit(1)
        # Finish three of the four in-flight tasks: one is still running, so
        # the pool is above the new limit and must not claim anything new.
        for index in (0, 1, 2):
            gates[index].set()
        await _until(lambda: worker.active_count == 1)
        await asyncio.sleep(0.1)
        assert len(started) == 4

        # Draining the last in-flight task brings the pool under the limit,
        # and only then is the next message claimed.
        gates[3].set()
        await _until(lambda: len(started) >= 5)

        for gate in gates[4:]:
            gate.set()
        results = [await handle.result(timeout=10) for handle in handles]
        await _until(lambda: worker.counts["succeeded"] == 8)

    assert results == list(range(8))
    assert worker.counts["claimed"] == 8
    assert worker.counts["failed"] == 0


async def test_manual_limit_rejects_invalid_values() -> None:
    scheduler = Scheduler(config=fast_config(builtin_worker=False))

    @task(name="adaptive.noop")
    async def noop() -> int:
        return 1

    scheduler.register(noop)
    async with Sandbox(scheduler=scheduler, concurrency=2) as sandbox:
        worker = sandbox.worker
        assert worker is not None
        with pytest.raises(ValueError):
            worker.set_concurrency_limit(0)


async def test_adaptive_back_off_keeps_in_flight_work() -> None:
    """A controller-driven scale-down never loses the tasks already running."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    finished: list[int] = []

    @task(name="adaptive.finish")
    async def finish(n: int) -> int:
        await asyncio.sleep(0.002)
        finished.append(n)
        return n

    scheduler.register(finish)
    adaptive = _adaptive(target_latency=1e-9)
    async with Sandbox(scheduler=scheduler, concurrency=4, adaptive=adaptive) as sandbox:
        handles = [await scheduler.enqueue(finish, i) for i in range(10)]
        results = [await handle.result(timeout=10) for handle in handles]
        worker = sandbox.worker
        assert worker is not None
        await _until(lambda: worker.concurrency == 1)

    assert results == list(range(10))
    assert sorted(finished) == list(range(10))
    assert worker.counts["failed"] == 0
