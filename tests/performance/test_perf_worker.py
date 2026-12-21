"""Worker hot-path benchmarks: measure, print, never assert performance claims.

Run with: pytest tests/performance/test_perf_worker.py -m perf -s
Numbers are environment-dependent; compare runs on the same machine.
"""

import asyncio
import time

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.core.context import TaskContext
from taskflow.core.task import TaskDefinition
from taskflow.execution.executor import wants_context
from taskflow.execution.timeout import run_callable_with_deadline

pytestmark = pytest.mark.perf

COUNT = 200
CONCURRENCY = 16


@task(name="perf.work")
async def perf_work(n: int) -> int:
    return n * 2


@task(name="perf.noop")
async def perf_noop() -> int:
    return 1


async def _worker_round() -> tuple[float, float]:
    """One benchmark round; returns (wall seconds, cpu seconds)."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(perf_work)
    async with Sandbox(scheduler=scheduler, concurrency=CONCURRENCY) as sandbox:
        cpu0, wall0 = time.process_time(), time.monotonic()
        handles = [await sandbox.scheduler.enqueue(perf_work, i) for i in range(COUNT)]
        results = [await handle.result(timeout=30) for handle in handles]
        wall = time.monotonic() - wall0
        cpu = time.process_time() - cpu0
    assert results == [i * 2 for i in range(COUNT)]
    return wall, cpu


async def test_worker_throughput_memory():
    rounds = [await _worker_round() for _ in range(3)]
    best_wall = min(wall for wall, _ in rounds)
    print(f"\n[perf] worker throughput: {COUNT / best_wall:.0f} tasks/s (best of {len(rounds)})")


async def test_worker_cpu_per_task():
    rounds = [await _worker_round() for _ in range(5)]
    best_cpu = min(cpu for _, cpu in rounds) / COUNT * 1e6
    best_wall = min(wall for wall, _ in rounds) / COUNT * 1e6
    print(f"\n[perf] worker cpu/task: {best_cpu:.1f} us  wall/task: {best_wall:.1f} us")


async def test_executor_execute_overhead():
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(perf_noop)
    await scheduler.start()
    try:
        definition = scheduler.registry.get("perf.noop")
        context = TaskContext(
            task_id="t", task_name="perf.noop", invocation_id="i", execution_id="e",
            attempt=1, queue="default", worker_id="w",
        )
        n = 5000
        for _ in range(100):
            await scheduler.executor.execute(definition, (), {}, context)
        start = time.perf_counter()
        for _ in range(n):
            await scheduler.executor.execute(definition, (), {}, context)
        per_call = (time.perf_counter() - start) / n
        print(f"\n[perf] AsyncioExecutor.execute: {per_call * 1e6:.2f} us/call over {n} calls")
    finally:
        await scheduler.stop()


async def test_wants_context_lookup():
    async def plain() -> int:
        return 1

    async def with_context(context: TaskContext) -> int:
        return 2

    plain_definition = TaskDefinition(func=plain, name="perf.plain")
    context_definition = TaskDefinition(func=with_context, name="perf.ctx")
    wants_context(plain_definition)
    wants_context(context_definition)
    n = 50000
    start = time.perf_counter()
    for _ in range(n):
        wants_context(plain_definition)
    cached = (time.perf_counter() - start) / n

    fresh = [TaskDefinition(func=plain, name=f"perf.fresh.{i}") for i in range(1000)]
    start = time.perf_counter()
    for definition in fresh:
        wants_context(definition)
    uncached = (time.perf_counter() - start) / len(fresh)
    print(f"\n[perf] wants_context: cached {cached * 1e6:.3f} us, first call {uncached * 1e6:.3f} us")


async def test_run_callable_with_deadline_fast_path():
    context = TaskContext(
        task_id="t", task_name="perf.noop", invocation_id="i", execution_id="e",
        attempt=1, queue="default", worker_id="w",
    )

    async def call() -> int:
        return 1

    n = 20000
    for _ in range(100):
        await run_callable_with_deadline(lambda: call(), context=context, timeout=None, kind="async")
    start = time.perf_counter()
    for _ in range(n):
        await run_callable_with_deadline(lambda: call(), context=context, timeout=None, kind="async")
    per_call = (time.perf_counter() - start) / n
    print(f"\n[perf] run_callable_with_deadline(async): {per_call * 1e6:.3f} us/call")


async def test_worker_semaphore_pipeline():
    """How much of the round is spent before/after the worker loop itself."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(perf_work)
    async with Sandbox(scheduler=scheduler, concurrency=CONCURRENCY) as sandbox:
        start = time.monotonic()
        handles = [await sandbox.scheduler.enqueue(perf_work, i) for i in range(COUNT)]
        enqueued = time.monotonic() - start
        while sandbox.worker.counts["succeeded"] < COUNT:
            await asyncio.sleep(0.0005)
        processed = time.monotonic() - start
        for handle in handles:
            await handle.result(timeout=30)
        finished = time.monotonic() - start
    print(
        f"\n[perf] pipeline: enqueue {enqueued * 1e3:.2f} ms, "
        f"worker makespan {processed * 1e3:.2f} ms, result wait {finished * 1e3:.2f} ms"
    )
