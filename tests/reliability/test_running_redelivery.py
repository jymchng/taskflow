"""A redelivered message must survive while its invocation record is RUNNING.

The queue lease and the execution record expire independently, so a message can
come back before recovery has moved the record out of RUNNING. Acking it then
would leave the invocation without any message to run it.
"""

import asyncio
import contextlib

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, middleware, task
from taskflow._utils import new_id, utcnow
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.core.messages import TaskMessage
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.persistence.models import ExecutionRecord
from taskflow.worker.worker import Worker


@pytest.fixture(params=["memory", "sqlite"])
async def scheduler(request, tmp_path):
    backends = {}
    if request.param == "sqlite":
        path = tmp_path / "redelivery.sqlite3"
        backends = {
            "queue": SQLiteQueue(path),
            "persistence": SQLitePersistence(path),
            "results": SQLiteResultStore(path),
            "coordination": SQLiteCoordination(path),
        }
    instance = Scheduler(
        # Slower than the queue lease below, so a crashed worker's message is
        # always redelivered before recovery reaches its invocation record.
        config=fast_config(builtin_worker=False, queue_recovery_interval=1.0),
        **backends,
    )
    await instance.start()
    yield instance
    await instance.stop(grace=0)


@contextlib.asynccontextmanager
async def running_worker(scheduler, name, *, renew_every=None, **options):
    options = {"lease_seconds": 10.0, "poll_timeout": 0.02, "heartbeat_interval": 1.0, **options}
    worker = Worker(scheduler=scheduler, name=name, **options)
    if renew_every is not None:  # before the first renewal is due
        worker._heartbeat._interval = renew_every  # below the public 1s minimum
    await worker.start()
    try:
        yield worker
    finally:
        await worker.stop(grace=0)


async def eventually(predicate, *, timeout=5.0):
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(0.01)


def duplicate_of(invocation_id, task_name):
    return TaskMessage(
        id=new_id("msg"),
        invocation_id=invocation_id,
        task_name=task_name,
        queue="default",
        payload=b"{}",
        created_at=utcnow(),
    )


async def settled(worker):
    """The result is visible before the attempt is finalized and acked."""

    async def succeeded():
        return worker.counts["succeeded"] == 1

    await eventually(succeeded)


async def crash(worker):
    """Stop everything a dead process stops; no handback, no lease renewal."""
    worker._loop_task.cancel()
    await asyncio.gather(worker._loop_task, return_exceptions=True)
    await worker._heartbeat.stop()


async def expire_leases(worker):
    """End the leases a crashed worker holds now, without waiting for them."""
    for claimed, _context, _lease, execution_id in worker._heartbeat._active.values():
        await worker._scheduler.queue.renew_lease(claimed, lease_seconds=0.01)
        assert await worker._scheduler.persistence.renew_execution_lease(
            execution_id, fence=claimed.lease.fence, lease_seconds=0.01
        )


async def test_crash_while_running_is_redelivered(scheduler):
    starts = []
    started = asyncio.Event()

    @task(name="redelivery.crash")
    async def body() -> str:
        starts.append(1)
        started.set()
        if len(starts) == 1:
            await asyncio.Event().wait()  # died here: never returns
        return "recovered"

    scheduler.register(body)
    async with running_worker(scheduler, "a", lease_seconds=0.5) as dead:
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started.wait(), 5)
        await crash(dead)
        async with running_worker(scheduler, "b", lease_seconds=1.0):
            assert await handle.result(timeout=6) == "recovered"
    assert len(starts) == 2


async def test_drain_hands_running_task_to_next_worker(scheduler):
    events = []
    started = asyncio.Event()

    @task(name="redelivery.drain")
    async def body() -> str:
        attempt = sum(event == "start" for event in events)
        events.append("start")
        started.set()
        if attempt == 0:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(0.05)  # slow cleanup must finish first
                events.append("unwound")
                raise
        # Outlive the drained attempt's lease: recovery must not touch us.
        await asyncio.sleep(1.2)
        return "handed over"

    scheduler.register(body)
    async with (
        running_worker(scheduler, "b", queues=("idle",)),
        running_worker(scheduler, "a", lease_seconds=0.5) as draining,
    ):
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started.wait(), 5)
        await draining.stop(grace=0.05)

        record = await scheduler.persistence.get_invocation(handle.id)
        assert record.status is TaskState.QUEUED
        history = await scheduler.persistence.get_execution_history(handle.id)
        assert [item.status for item in history.items] == [ExecutionStatus.ABANDONED]

        async with running_worker(scheduler, "c") as successor:
            assert await handle.result(timeout=5) == "handed over"
            assert successor.counts["skipped_stale"] == 0
    assert events == ["start", "unwound", "start"]


async def test_live_owner_is_not_robbed_by_a_duplicate(scheduler):
    starts = []
    started, finish = asyncio.Event(), asyncio.Event()

    @task(name="redelivery.live")
    async def body() -> str:
        starts.append(1)
        started.set()
        await finish.wait()
        return "owner"

    scheduler.register(body)
    async with running_worker(scheduler, "a", concurrency=1) as owner:
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started.wait(), 5)
        async with running_worker(scheduler, "b", lease_seconds=0.4) as other:
            await scheduler.queue.enqueue(duplicate_of(handle.id, "redelivery.live"))

            async def deferred_twice():
                return other.counts["deferred"] >= 2

            await eventually(deferred_twice)
            record = await scheduler.persistence.get_invocation(handle.id)
            assert (record.status, record.worker_id) == (TaskState.RUNNING, owner.id)

            finish.set()
            assert await handle.result(timeout=5) == "owner"

            async def duplicate_acked():
                stale = other.counts["skipped_stale"] + owner.counts["skipped_stale"]
                depths = await scheduler.queue.depths(["default"])
                return stale == 1 and depths["default"] == 0

            await eventually(duplicate_acked)
    assert len(starts) == 1


@pytest.mark.parametrize("path", ["unknown_task", "queue_wait_expired"])
async def test_early_exits_keep_the_message_of_a_running_invocation(scheduler, path):
    """Paths that settle a message before the claim obey the same rule."""

    @task(name="redelivery.early", queue_wait_timeout=0.01)
    async def body() -> None: ...

    scheduler.register(body)
    handle = await scheduler.enqueue(body)
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=2.0, lease_seconds=10)
    for target, source in (
        (TaskState.CLAIMED, TaskState.QUEUED),
        (TaskState.RUNNING, TaskState.CLAIMED),
    ):
        assert await scheduler.persistence.transition_invocation(
            handle.id, to_status=target, expected_from=frozenset({source}), worker_id="other"
        )
    if path == "unknown_task":
        claimed.message.task_name = "redelivery.missing"
    await asyncio.sleep(0.02)

    worker = Worker(scheduler=scheduler, name="early")
    await worker._process(claimed)

    assert worker.counts["deferred"] == 1
    assert (await scheduler.queue.stats("default")).delayed == 1
    record = await scheduler.persistence.get_invocation(handle.id)
    assert record.status is TaskState.RUNNING
    assert (await scheduler.list_dead_letters()).total == 0


async def test_task_outliving_its_lease_runs_once(scheduler):
    """Heartbeats keep the execution record alive, not just the message."""
    starts = []

    @task(name="redelivery.long")
    async def body() -> str:
        starts.append(1)
        await asyncio.sleep(2.5)
        return "finished"

    scheduler.register(body)
    async with running_worker(scheduler, "a", renew_every=0.2, lease_seconds=1.0) as worker:
        handle = await scheduler.enqueue(body)
        assert await handle.result(timeout=8) == "finished"
        await settled(worker)
        assert worker.counts["skipped_stale"] == 0
    assert len(starts) == 1
    history = await scheduler.persistence.get_execution_history(handle.id)
    assert [item.status for item in history.items] == [ExecutionStatus.SUCCEEDED]


async def test_crash_after_renewals_is_still_recovered(scheduler):
    starts = []

    @task(name="redelivery.renewed_crash")
    async def body() -> str:
        starts.append(1)
        if len(starts) == 1:
            await asyncio.Event().wait()
        return "recovered"

    scheduler.register(body)
    async with running_worker(scheduler, "a", renew_every=0.1, lease_seconds=0.6) as dead:
        handle = await scheduler.enqueue(body)
        await asyncio.sleep(1.3)  # two leases: only renewals keep it owned
        record = await scheduler.persistence.get_invocation(handle.id)
        assert (record.status, record.worker_id) == (TaskState.RUNNING, dead.id)
        await crash(dead)
        async with running_worker(scheduler, "b", lease_seconds=1.0):
            assert await handle.result(timeout=6) == "recovered"
    assert len(starts) == 2


@pytest.mark.parametrize(
    "ending", ["success", "failure", "retryable", "timeout", "cancelled", "drain"]
)
async def test_stale_owner_cannot_settle_the_new_owners_claim(scheduler, ending):
    """A stalls, B takes over and runs; A's late outcome must change nothing."""
    release = {1: asyncio.Event(), 2: asyncio.Event()}
    starts = []

    @task(
        name="redelivery.stale",
        retries=1 if ending == "retryable" else 0,
        timeout=4.0 if ending == "timeout" else None,
    )
    async def body() -> str:
        starts.append(1)
        attempt = len(starts)
        await release[attempt].wait()
        if attempt == 1 and ending in ("failure", "retryable"):
            raise ValueError("stale failure")
        return f"attempt {attempt}"

    async def second_attempt_started():
        return len(starts) == 2

    async def released():  # by recovery; B would otherwise defer the message
        return (await persistence.get_invocation(handle.id)).status is TaskState.QUEUED

    scheduler.register(body)
    persistence = scheduler.persistence
    async with running_worker(scheduler, "a") as stale:
        handle = await scheduler.enqueue(body)
        await eventually(lambda: asyncio.sleep(0, bool(starts)))
        await crash(stale)  # only stops claiming and heartbeats: the body lives on
        (attempt,) = stale._active
        await expire_leases(stale)
        await eventually(released)
        async with running_worker(scheduler, "b") as owner:
            await eventually(second_attempt_started)
            if ending == "cancelled":
                first = (await persistence.get_execution_history(handle.id)).items[0]
                assert await scheduler.executor.cancel_execution(first.id)
            elif ending == "drain":
                await stale.stop(grace=0)
            elif ending != "timeout":
                release[1].set()
            await asyncio.wait({attempt}, timeout=8)
            assert attempt.done()

            record = await persistence.get_invocation(handle.id)
            assert (record.status, record.worker_id) == (TaskState.RUNNING, owner.id)
            assert await scheduler.results.get_result(handle.id) is None
            assert (await scheduler.list_dead_letters()).total == 0
            assert stale.counts["skipped_stale"] == 1
            # B's message is still in flight: A neither acked nor requeued it.
            stats = await scheduler.queue.stats("default")
            assert (stats.in_flight, stats.ready, stats.delayed) == (1, 0, 0)

            release[2].set()
            assert await handle.result(timeout=5) == "attempt 2"
            await settled(owner)
    history = await persistence.get_execution_history(handle.id)
    assert [item.status for item in history.items] == [
        ExecutionStatus.LOST,
        ExecutionStatus.SUCCEEDED,
    ]


async def test_worker_reclaiming_its_own_message_keeps_renewing(scheduler):
    """The end of its lost first attempt must not stop renewals of the second."""
    release = [asyncio.Event(), asyncio.Event()]
    started = [asyncio.Event(), asyncio.Event()]
    starts = []

    @task(name="redelivery.reclaims_own")
    async def body() -> str:
        attempt = len(starts)
        starts.append(1)
        started[attempt].set()
        await release[attempt].wait()
        return f"attempt {attempt + 1}"

    scheduler.register(body)
    persistence = scheduler.persistence
    async with running_worker(
        scheduler, "a", concurrency=2, lease_seconds=3600, renew_every=3600
    ) as worker:
        handle = await scheduler.enqueue(body)
        await asyncio.wait_for(started[0].wait(), 30)
        await expire_leases(worker)
        await asyncio.wait_for(started[1].wait(), 30)

        release[0].set()
        await eventually(lambda: asyncio.sleep(0, worker.counts["skipped_stale"] == 1), timeout=30)
        current = (await persistence.get_execution_history(handle.id)).items[-1]
        assert current.status is ExecutionStatus.RUNNING
        # Shorten the lease, then let one heartbeat restore it.
        assert await persistence.renew_execution_lease(
            current.id, fence=current.fence, lease_seconds=60
        )
        await worker._heartbeat._renew_leases()
        renewed = (await persistence.get_execution_history(handle.id)).items[-1]
        assert (renewed.lease_expires_at - utcnow()).total_seconds() > 600

        release[1].set()
        assert await handle.result(timeout=30) == "attempt 2"
    assert len(starts) == 2


async def test_claim_taken_over_before_the_start_does_not_execute(scheduler):
    """Losing the claim while waiting to start must not run the body."""
    ran = []

    @task(name="redelivery.overtaken")
    async def body() -> None:
        ran.append(1)

    @middleware()
    class Overtake:
        async def before_execution(self, context, definition):
            await scheduler.persistence.start_execution(
                ExecutionRecord(
                    id="exe-other", invocation_id=context.invocation_id, attempt=1, fence=99
                )
            )

    scheduler.register(body)
    scheduler.middlewares.add_global(Overtake())
    handle = await scheduler.enqueue(body)
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=2.0, lease_seconds=10)
    worker = Worker(scheduler=scheduler, name="slow")
    await worker._process(claimed)

    assert ran == []
    assert worker.counts["skipped_stale"] == 1
    record = await scheduler.persistence.get_invocation(handle.id)
    assert record.status is TaskState.CLAIMED
    assert (await scheduler.queue.stats("default")).in_flight == 1  # not acked


async def test_worker_death_after_a_final_failure_is_recovered(scheduler, monkeypatch):
    """The attempt stays recoverable until the terminal state is written."""

    @task(name="redelivery.dies_failing")
    async def body() -> None:
        raise ValueError("boom")

    persistence = scheduler.persistence
    transition = persistence.transition_invocation

    async def dies_before_the_terminal_state(invocation_id, **changes):
        if changes["to_status"] is TaskState.FAILED:
            raise ConnectionError("worker died")
        return await transition(invocation_id, **changes)

    scheduler.register(body)
    handle = await scheduler.enqueue(body)
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=2.0, lease_seconds=0.3)
    monkeypatch.setattr(persistence, "transition_invocation", dies_before_the_terminal_state)
    with pytest.raises(ConnectionError):
        await Worker(scheduler=scheduler, name="dying")._process(claimed)
    monkeypatch.undo()

    async def requeued():
        return (await persistence.get_invocation(handle.id)).status is TaskState.QUEUED

    await eventually(requeued)


@contextlib.asynccontextmanager
async def paused_before_the_retry(scheduler):
    """A failed attempt whose owner is still in its on_retry hook.

    Yields the handle, a duplicate of its message, the owner and its attempt's
    execution. The owner continues when the block ends.
    """
    paused, resume = asyncio.Event(), asyncio.Event()
    starts = []

    @task(name="redelivery.slow_hook", retries=3, retry_delay=0.01)
    async def body() -> str:
        starts.append(1)
        if len(starts) == 1:
            raise ValueError("boom")
        return f"start {len(starts)}"

    @middleware()
    class SlowHook:
        async def on_retry(self, context, definition, exception, delay):
            paused.set()
            await resume.wait()

    scheduler.register(body)
    scheduler.middlewares.add_global(SlowHook())
    handle = await scheduler.enqueue(body)
    claimed = await scheduler.queue.dequeue(queues=["default"], timeout=2.0, lease_seconds=3600)
    owner = Worker(scheduler=scheduler, name="owner", lease_seconds=3600)
    attempt = asyncio.create_task(owner._process(claimed))
    await asyncio.wait_for(paused.wait(), 30)
    assert await handle.status() is TaskState.RETRYING
    [execution] = (await scheduler.persistence.get_execution_history(handle.id)).items
    await scheduler.queue.enqueue(duplicate_of(handle.id, "redelivery.slow_hook"))
    try:
        yield handle, owner, execution
    finally:
        resume.set()
        await asyncio.wait_for(attempt, 30)


async def test_message_of_a_retrying_invocation_waits_for_its_owner(scheduler):
    async with paused_before_the_retry(scheduler) as (handle, owner, _execution):
        duplicate = await scheduler.queue.dequeue(queues=["default"], timeout=2.0, lease_seconds=60)
        other = Worker(scheduler=scheduler, name="other")
        await other._process(duplicate)
        assert other.counts["deferred"] == 1  # neither acked nor used to start the task
        assert await handle.status() is TaskState.RETRYING
    assert owner.counts["retried"] == 1
    history = (await scheduler.persistence.get_execution_history(handle.id)).items
    assert [item.status for item in history] == [ExecutionStatus.FAILED]
    async with running_worker(scheduler, "b"):
        assert await handle.result(timeout=30) == "start 2"


async def test_owner_that_lost_its_lease_does_not_submit_the_retry(scheduler):
    """Its record belongs to the worker that took over, and may be finished."""
    async with paused_before_the_retry(scheduler) as (handle, owner, execution):
        assert await scheduler.persistence.renew_execution_lease(
            execution.id, fence=execution.fence, lease_seconds=0.01
        )

        async def lost():
            history = await scheduler.persistence.get_execution_history(handle.id)
            return history.items[0].status is ExecutionStatus.LOST

        await eventually(lost, timeout=30)
        async with running_worker(scheduler, "b"):
            assert await handle.result(timeout=30) == "start 2"
    assert owner.counts["retried"] == 0
    assert owner.counts["skipped_stale"] == 1
    assert await handle.status() is TaskState.SUCCEEDED
