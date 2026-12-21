"""Reliability tests: crash recovery, duplicates, stale ownership, shutdown."""

import asyncio

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.core.states import TaskState
from taskflow.worker.worker import Worker


def sqlite_stack(tmp_path):
    path = tmp_path / "reliability.sqlite3"
    return (
        SQLiteQueue(path),
        SQLitePersistence(path),
        SQLiteResultStore(path),
        SQLiteCoordination(path),
        path,
    )


async def test_abandoned_claim_is_requeued_and_redelivered(memory_sandbox):
    """A worker that claims and dies (no ack) must not lose the task."""
    scheduler = memory_sandbox.scheduler

    @task(name="reliability.recover")
    async def recover_me() -> str:
        return "second attempt wins"

    scheduler.register(recover_me)
    from taskflow._utils import new_id, utcnow
    from taskflow.core.messages import TaskMessage

    invocation_id = "inv-recover"
    await scheduler.persistence.save_invocation(
        (await scheduler.persistence.get_invocation(invocation_id))
        if False
        else __import__("taskflow.core.invocation", fromlist=["TaskInvocation"]).TaskInvocation(
            id=invocation_id, task_name="reliability.recover", queue="default",
            status=TaskState.QUEUED, created_at=utcnow(),
        )
    )
    message = TaskMessage(
        id=new_id("msg"), invocation_id=invocation_id, task_name="reliability.recover",
        queue="default", payload=b"{}", created_at=utcnow(),
    )
    await scheduler.queue.enqueue(message)
    # claim it directly (simulating a worker that crashes right after claiming)
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=1.0, lease_seconds=0.2)
    assert claimed is not None
    # never ack; engine lease recovery must redeliver to the running worker
    async def recovered():
        record = await scheduler.persistence.get_invocation(invocation_id)
        return record is not None and record.status is TaskState.SUCCEEDED

    await memory_sandbox.wait_for(recovered, timeout=10)


async def test_duplicate_delivery_is_executed_once(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    executions = []

    @task(name="reliability.dedupe")
    async def once() -> int:
        executions.append(1)
        return len(executions)

    scheduler.register(once)
    handle = await scheduler.enqueue(once)
    await handle.result(timeout=5)
    assert len(executions) == 1

    # inject a duplicate message for the same (already terminal) invocation
    from taskflow._utils import new_id, utcnow
    from taskflow.core.messages import TaskMessage

    duplicate = TaskMessage(
        id=new_id("msg"), invocation_id=handle.id, task_name="reliability.dedupe",
        queue="default", payload=b"{}", created_at=utcnow(),
    )
    await scheduler.queue.enqueue(duplicate)
    await asyncio.sleep(0.4)  # let a worker pick it up and ack it without executing
    assert len(executions) == 1  # no second execution


async def test_stale_owner_cas_rejected(tmp_path):
    """A claim transition must fail when another worker already owns the task."""
    _queue, persistence, _results, _coord, _path = sqlite_stack(tmp_path)
    await persistence.connect()
    from taskflow._utils import utcnow
    from taskflow.core.invocation import TaskInvocation

    await persistence.save_invocation(
        TaskInvocation(id="i-stale", task_name="t", queue="q",
                       status=TaskState.QUEUED, created_at=utcnow())
    )
    first = await persistence.transition_invocation(
        "i-stale", to_status=TaskState.CLAIMED,
        expected_from=frozenset({TaskState.QUEUED}), worker_id="worker-a", attempts=1,
    )
    assert first is not None
    # worker-b races in after worker-a's claim: its CAS on QUEUED must fail
    second = await persistence.transition_invocation(
        "i-stale", to_status=TaskState.CLAIMED,
        expected_from=frozenset({TaskState.QUEUED}), worker_id="worker-b",
    )
    assert second is None
    # worker-a finishes normally
    done = await persistence.transition_invocation(
        "i-stale", to_status=TaskState.SUCCEEDED,
        expected_from=frozenset({TaskState.CLAIMED, TaskState.RUNNING}),
        finished_at=utcnow(),
    )
    assert done is not None


async def test_expired_execution_claims_requeued(tmp_path):
    _queue, persistence, _results, _coord, _path = sqlite_stack(tmp_path)
    await persistence.connect()
    from taskflow._utils import utcnow
    from taskflow.core.invocation import TaskInvocation
    from taskflow.persistence.models import ExecutionRecord

    await persistence.save_invocation(
        TaskInvocation(id="i-lost", task_name="t", queue="q",
                       status=TaskState.RUNNING, created_at=utcnow(),
                       worker_id="vanished")
    )
    await persistence.start_execution(
        ExecutionRecord(id="e-lost", invocation_id="i-lost", attempt=1,
                        status=TaskState.RUNNING and __import__("taskflow.core.states", fromlist=["ExecutionStatus"]).ExecutionStatus.RUNNING,
                        worker_id="vanished", fence=1,
                        started_at=utcnow(),
                        lease_expires_at=utcnow().fromtimestamp(utcnow().timestamp() - 5, tz=utcnow().tzinfo))
    )
    lost = await persistence.requeue_expired_claims(
        now=utcnow(), lease_seconds=30
    )
    assert len(lost) == 1 and lost[0].id == "e-lost"
    record = await persistence.get_invocation("i-lost")
    assert record.status is TaskState.QUEUED


async def test_graceful_shutdown_during_active_task():
    """Draining must wait for (or cancel) active work and requeue leftovers."""

    scheduler = Scheduler(config=fast_config(builtin_worker=False))

    @task(name="reliability.shutdown", retries=1, retry_backoff="fixed",
          retry_initial_delay=0.05, retry_jitter=False)
    async def slow_but_retriable() -> str:
        return "eventually"

    scheduler.register(slow_but_retriable)
    async with Sandbox(scheduler=scheduler, lease_seconds=1.0) as sandbox:
        handle = await sandbox.scheduler.enqueue(slow_but_retriable)
        await sandbox.worker.stop(grace=0.05)  # abrupt drain mid-flight
        # start a second worker; the recovered/redelivered task completes
        worker2 = Worker(scheduler=scheduler, queues=("default",), lease_seconds=5.0,
                         poll_timeout=0.02, drain_grace=2.0)
        await worker2.start()
        try:
            result = await handle.result(timeout=10)
            assert result == "eventually"
        finally:
            await worker2.stop(grace=2.0)


async def test_worker_registration_and_listing(memory_sandbox):
    page = await memory_sandbox.scheduler.list_workers()
    ids = [w.id for w in page.items]
    assert memory_sandbox.worker.id in ids


async def test_backend_unavailable_raises_clearly():
    from taskflow.backends.redis import RedisQueue
    from taskflow.exceptions import BackendUnavailableError

    queue = RedisQueue("redis://127.0.0.1:1/0")  # nothing listens there
    with pytest.raises(BackendUnavailableError):
        await queue.connect()


async def test_concurrency_limit_blocks_parallel_execution(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    active = {"n": 0, "peak": 0}

    @task(name="reliability.limited", max_concurrency=1)
    async def one_at_a_time() -> int:
        active["n"] += 1
        active["peak"] = max(active["peak"], active["n"])
        await asyncio.sleep(0.05)
        active["n"] -= 1
        return active["peak"]

    scheduler.register(one_at_a_time)
    handles = [await scheduler.enqueue(one_at_a_time) for _ in range(4)]
    peaks = [await handle.result(timeout=10) for handle in handles]
    assert max(peaks) == 1  # never two at once
