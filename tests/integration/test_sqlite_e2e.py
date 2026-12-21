"""End-to-end tests on the SQLite backend (durability + restarts)."""

import asyncio
from datetime import UTC, datetime, timedelta

from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)


def sqlite_scheduler(tmp_path, **overrides):
    path = tmp_path / "tf.sqlite3"
    return Scheduler(
        config=fast_config(builtin_worker=False, **overrides),
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    ), path


@task()
async def add(a: int, b: int) -> int:
    return a + b


async def test_sqlite_end_to_end(tmp_path):
    scheduler, _path = sqlite_scheduler(tmp_path)
    scheduler.register(add)
    async with Sandbox(scheduler=scheduler, lease_seconds=3.0) as sandbox:
        handle = await sandbox.scheduler.enqueue(add, 20, 22)
        assert await handle.result(timeout=10) == 42
        page = await sandbox.scheduler.list_tasks(status="succeeded")
        assert page.total >= 1


async def test_delayed_task_survives_process_restart(tmp_path):
    """A persisted delayed invocation must fire after a full restart cycle."""
    scheduler, path = sqlite_scheduler(tmp_path)
    scheduler.register(add)
    await scheduler.start()
    run_at = datetime.now(tz=UTC) + timedelta(seconds=0.6)
    handle = await scheduler.schedule_once(add, 5, 6, run_at=run_at)
    info = await handle.info()
    assert info["status"] == "scheduled"
    await scheduler.stop(grace=1.0)

    # "restart": brand-new scheduler/worker processes over the same file
    restarted = Scheduler(
        config=fast_config(builtin_worker=False),
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    )
    restarted.register(add)
    async with Sandbox(scheduler=restarted, lease_seconds=3.0):
        # handles bind to a scheduler; rebind to the restarted one
        rebound = restarted.task_handle(handle.id)
        result = await rebound.result(timeout=10)
        assert result == 11
        assert (await rebound.status()).value == "succeeded"


async def test_interval_schedule_survives_restart(tmp_path):
    scheduler, path = sqlite_scheduler(tmp_path)
    scheduler.register(add)
    await scheduler.start()
    schedule = await scheduler.schedule_interval(add, every=0.2, kwargs={"a": 1, "b": 2}, max_runs=2)
    await scheduler.stop(grace=1.0)

    restarted = Scheduler(
        config=fast_config(builtin_worker=False),
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    )
    restarted.register(add)
    async with Sandbox(scheduler=restarted, lease_seconds=3.0):
        from taskflow.core.states import ScheduleStatus

        async def completed():
            record = await restarted.get_schedule_record(schedule.id)
            return record is not None and record.status is ScheduleStatus.COMPLETED

        await restarted_wait(restarted, completed, timeout=10)
        record = await restarted.get_schedule_record(schedule.id)
        assert record is not None and record.run_count == 2


async def restarted_wait(scheduler, predicate, *, timeout):
    import asyncio

    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        if await predicate():
            return
        if asyncio.get_running_loop().time() > deadline:
            raise TimeoutError
        await asyncio.sleep(0.05)


async def test_outbox_transactional_dispatch(tmp_path):
    """SQLite persistence supports the outbox; dispatch must still complete."""
    scheduler, _path = sqlite_scheduler(tmp_path)
    scheduler.register(add)
    async with Sandbox(scheduler=scheduler, lease_seconds=3.0) as sandbox:
        assert sandbox.scheduler.dispatcher.uses_outbox
        handle = await sandbox.scheduler.enqueue(add, 3, 4)
        assert await handle.result(timeout=10) == 7


async def test_idempotency_key_deduplicates(tmp_path):
    scheduler, _path = sqlite_scheduler(tmp_path)
    scheduler.register(add)

    @task()
    async def payment(order_id: int) -> str:
        return f"charged-{order_id}"

    scheduler.register(payment)
    async with Sandbox(scheduler=scheduler, lease_seconds=3.0) as sandbox:
        first = await sandbox.scheduler.enqueue(payment, order_id=1, idempotency_key="payment-1")
        await first.result(timeout=10)
        second = await sandbox.scheduler.enqueue(payment, order_id=1, idempotency_key="payment-1")
        assert second.id == first.id  # deduplicated: same invocation
        page = await sandbox.scheduler.list_tasks(task_name=payment.__taskflow_definition__.name)
        assert page.total == 1


async def test_two_schedulers_do_not_double_fire(tmp_path):
    """Concurrent engines on one SQLite file must not duplicate schedule fires."""
    scheduler_a, path = sqlite_scheduler(tmp_path)
    scheduler_b = Scheduler(
        config=fast_config(builtin_worker=False),
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    )
    for s in (scheduler_a, scheduler_b):
        s.register(add)

    fired = []

    @task(name="coordination.counter")
    async def counter() -> int:
        fired.append(1)
        return len(fired)

    scheduler_a.register(counter)
    scheduler_b.register(counter)

    async def run_both():
        await scheduler_a.start()
        await scheduler_b.start()
        schedule = await scheduler_a.schedule_interval(
            counter, every=0.25, max_runs=2, misfire_policy="skip"
        )
        from taskflow.core.states import ScheduleStatus

        deadline = asyncio.get_running_loop().time() + 10
        record = None
        while True:
            record = await scheduler_a.get_schedule_record(schedule.id)
            if record is not None and record.status is ScheduleStatus.COMPLETED:
                break
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError("schedule did not complete")
            await asyncio.sleep(0.05)
        return schedule, record

    _schedule, record = await run_both()
    assert record is not None and record.run_count == 2
    page = await scheduler_a.list_tasks(task_name="coordination.counter")
    assert page.total == 2  # exactly two fires across both engines
    await scheduler_a.stop(grace=1.0)
    await scheduler_b.stop(grace=1.0)
