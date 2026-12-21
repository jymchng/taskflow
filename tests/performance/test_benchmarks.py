"""Performance benchmarks: measure, print, and record (never assert claims).

Run with: pytest tests/performance -m perf -s
The numbers below are environment-dependent; DELIVERY.md records the values
measured in the reference environment for this release.
"""

import time

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)

pytestmark = pytest.mark.perf


@task()
async def noop() -> int:
    return 1


@task(name="bench.work")
async def bench_work(n: int) -> int:
    return n * 2


async def measure_enqueue_throughput(scheduler, count: int) -> float:
    # dispatch with the engine disabled path (direct queue) for transport-only cost
    scheduler.register(noop)
    await scheduler.start()
    await scheduler.queue.connect()
    from taskflow._utils import new_id, utcnow
    from taskflow.core.messages import TaskMessage

    start = time.monotonic()
    for _ in range(count):
        message = TaskMessage(
            id=new_id("msg"), invocation_id=new_id("inv"), task_name=noop.__taskflow_definition__.name,
            queue="default", payload=b'{"args": [], "kwargs": {}}', created_at=utcnow(),
        )
        await scheduler.queue.enqueue(message)
    duration = time.monotonic() - start
    await scheduler.stop()
    return count / duration


async def measure_end_to_end_latency(scheduler, count: int = 50) -> float:
    async with Sandbox(scheduler=scheduler) as sandbox:
        start = time.monotonic()
        for _ in range(count):
            handle = await sandbox.scheduler.enqueue(noop)
            await handle.result(timeout=10)
        duration = time.monotonic() - start
    return duration / count


async def test_memory_enqueue_throughput():
    scheduler = Scheduler(config=fast_config(engine_enabled=False, builtin_worker=False))
    throughput = await measure_enqueue_throughput(scheduler, 2000)
    print(f"\n[bench] memory enqueue throughput: {throughput:.0f} msg/s")
    assert throughput > 500  # sanity floor, not a performance claim


async def test_sqlite_enqueue_throughput(tmp_path):
    scheduler = Scheduler(
        config=fast_config(engine_enabled=False, builtin_worker=False),
        queue=SQLiteQueue(tmp_path / "perf.sqlite3"),
        persistence=SQLitePersistence(tmp_path / "perf.sqlite3"),
        results=SQLiteResultStore(tmp_path / "perf.sqlite3"),
        coordination=SQLiteCoordination(tmp_path / "perf.sqlite3"),
    )
    throughput = await measure_enqueue_throughput(scheduler, 500)
    print(f"\n[bench] sqlite enqueue throughput: {throughput:.0f} msg/s")
    assert throughput > 50


async def test_memory_end_to_end_latency():
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(noop)
    latency = await measure_end_to_end_latency(scheduler)
    print(f"\n[bench] memory end-to-end latency: {latency * 1000:.1f} ms/task")
    assert latency < 1.0


async def test_worker_throughput_memory():
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    scheduler.register(bench_work)
    async with Sandbox(scheduler=scheduler, concurrency=16) as sandbox:
        count = 200
        start = time.monotonic()
        handles = [await sandbox.scheduler.enqueue(bench_work, i) for i in range(count)]
        results = [await handle.result(timeout=30) for handle in handles]
        duration = time.monotonic() - start
    assert results == [i * 2 for i in range(count)]
    print(f"\n[bench] memory worker throughput: {count / duration:.0f} tasks/s")
    assert count / duration > 20
