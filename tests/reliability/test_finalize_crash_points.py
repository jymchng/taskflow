"""A worker dying while it settles a failed attempt must not strand the task.

Each scenario runs once per backend call the worker makes after the task body
ended, and the worker dies just before that call. A second worker must then
bring the invocation to the same end (#251, #252).
"""

import asyncio
import contextlib
import inspect
import sys
from contextvars import ContextVar

import pytest
from tests.contract.services import fake_redis_client
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow._utils import new_id
from taskflow.backends import memory, redis, sqlite
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.exceptions import TaskExecutionError, TaskTimeoutError
from taskflow.persistence.models import ExecutionRecord
from taskflow.worker.worker import Worker

_finalizing: ContextVar[bool] = ContextVar("finalizing", default=False)


class Crash(Exception):
    """The simulated death of the worker process."""


class Process:
    """Counts the backend calls of a finalizing worker, and dies at one."""

    def __init__(self, dies_before: int) -> None:
        self.dies_before = dies_before
        self.calls: list[str] = []
        self.dead = False
        self.died = asyncio.Event()

    def spend(self, call: str) -> None:
        if not self.dead and _finalizing.get():
            self.calls.append(call)
            if len(self.calls) > self.dies_before:
                self.dead = True
                self.died.set()
        if self.dead:
            raise Crash(call)


class Connection:
    """A backend as seen by one process; a dead process reaches nothing."""

    def __init__(self, backend, process: Process) -> None:
        self._backend, self._process = backend, process

    def __getattr__(self, name):
        value = getattr(self._backend, name)
        if not inspect.iscoroutinefunction(value):
            return value

        async def call(*args, **kwargs):
            self._process.spend(name)
            return await value(*args, **kwargs)

        return call


@pytest.fixture(autouse=True)
def short_deferrals(monkeypatch):
    monkeypatch.setattr(sys.modules[Worker.__module__], "_MAX_DEFER_SECONDS", 0.05)


@pytest.fixture(params=["memory", "sqlite", "redis"])
def new_backends(request, tmp_path):
    """Builds the four backends over a store of their own."""

    def build():
        if request.param == "memory":
            classes = (memory.MemoryQueue, memory.MemoryPersistence)
            classes += (memory.MemoryResultStore, memory.MemoryCoordination)
            made = [cls() for cls in classes]
        elif request.param == "sqlite":
            path = tmp_path / f"{new_id('db')}.sqlite3"
            classes = (sqlite.SQLiteQueue, sqlite.SQLitePersistence)
            classes += (sqlite.SQLiteResultStore, sqlite.SQLiteCoordination)
            made = [cls(path) for cls in classes]
        else:
            client = fake_redis_client()
            classes = (redis.RedisQueue, redis.RedisPersistence)
            classes += (redis.RedisResultStore, redis.RedisCoordination)
            made = [cls(client=client) for cls in classes]
        return dict(zip(("queue", "persistence", "results", "coordination"), made, strict=True))

    return build


@contextlib.asynccontextmanager
async def running(backends, body, **options):
    """A scheduler with one worker."""
    scheduler = Scheduler(config=fast_config(builtin_worker=False, **options), **backends)
    scheduler.register(body)
    await scheduler.start()
    worker = Worker(scheduler=scheduler, lease_seconds=2, poll_timeout=0.02, heartbeat_interval=1)
    try:
        yield scheduler, worker
    finally:
        with contextlib.suppress(Crash):
            await worker.stop(grace=0)
        with contextlib.suppress(Crash):
            await scheduler.stop(grace=0)


async def settle_with_crash(backends, body, dies_before: int, **options):
    """Run *body* on a worker that dies, then on a second one.

    Returns the finished handle's status, its result or error, and the calls the
    first worker made. The last call is the one it died at, unless it survived.
    """
    process = Process(dies_before)
    connections = {name: Connection(backend, process) for name, backend in backends.items()}
    async with running(connections, body, **options) as (first, worker):
        finalize, held = worker._finalize, []
        finalized = asyncio.Event()

        async def finalizing(claimed, invocation, definition, context, execution_id, outcome):
            held.append((claimed, execution_id))
            token = _finalizing.set(True)
            try:
                await finalize(claimed, invocation, definition, context, execution_id, outcome)
            finally:
                _finalizing.reset(token)
                finalized.set()

        worker._finalize = finalizing
        handle = await first.enqueue(body)
        await worker.start()
        await asyncio.wait_for(finalized.wait(), 30)

        if process.dead:  # its leases run out
            claimed, execution_id = held[0]
            with contextlib.suppress(Exception):  # already acknowledged
                await backends["queue"].renew_lease(claimed, lease_seconds=0.01)
            await backends["persistence"].renew_execution_lease(
                execution_id, fence=claimed.lease.fence, lease_seconds=0.01
            )
        else:
            process.dead = True  # it stops here, having settled the attempt
        async with running(backends, body) as (second, survivor):
            await survivor.start()
            handle = second.task_handle(handle.id)
            try:
                result = await handle.result(timeout=20)
            except (TaskExecutionError, TaskTimeoutError, TimeoutError) as exc:
                result = exc
            return await handle.status(), result, process.calls


async def every_crash_point(new_backends, make_body, expected, **options) -> list[str]:
    """Returns the calls of a worker that survives finalizing."""

    async def settle(point: int):
        return await settle_with_crash(new_backends(), make_body(), point, **options)

    survived = await settle(1000)
    points = len(survived[2])
    assert 0 < points < 1000
    outcomes = [survived, *await asyncio.gather(*map(settle, range(points)))]
    stranded = [
        f"died at {calls}: {status}, {result!r}"
        for status, result, calls in outcomes
        if not expected(status, result)
    ]
    assert not stranded, "\n".join(stranded)
    return survived[2]


@pytest.mark.parametrize("outbox", [True, False], ids=["outbox", "direct"])
async def test_failed_attempt_is_retried_whenever_the_worker_dies(new_backends, outbox):
    def make_body():
        starts = []

        @task(name="crash.retried", retries=4, retry_delay=0.01)
        async def body() -> str:
            starts.append(1)
            if len(starts) == 1:
                raise ValueError("boom")
            return "recovered"

        return body

    def expected(status, result) -> bool:
        return (status, result) == (TaskState.SUCCEEDED, "recovered")

    # Without an engine of its own, the worker's scheduler enqueues directly.
    calls = await every_crash_point(new_backends, make_body, expected, engine_enabled=outbox)
    assert calls[-1] == "acknowledge" and "save_dead_letter" not in calls


@pytest.mark.parametrize("timed_out", [False, True], ids=["failed", "timed-out"])
async def test_exhausted_attempt_becomes_terminal_whenever_the_worker_dies(new_backends, timed_out):
    def make_body():
        if timed_out:

            @task(name="crash.timed_out", timeout=0.05, retries=0)
            async def body() -> None:
                await asyncio.Event().wait()
        else:

            @task(name="crash.exhausted", retries=0)
            async def body() -> None:
                raise ValueError("boom")

        return body

    def expected(status, result) -> bool:
        if timed_out:
            return status is TaskState.TIMED_OUT and isinstance(result, TaskTimeoutError)
        return status is TaskState.FAILED and isinstance(result, TaskExecutionError)

    calls = await every_crash_point(new_backends, make_body, expected)
    assert calls[-1] == "acknowledge"


async def test_retry_message_arriving_before_the_record_is_queued(new_backends, monkeypatch):
    """Another scheduler can relay the retry while its worker is about to requeue."""
    starts = []

    @task(name="crash.early_message", retries=3, retry_delay=0)
    async def body() -> str:
        starts.append(1)
        if len(starts) == 1:
            raise ValueError("boom")
        return "retried"

    async with running(new_backends(), body) as (scheduler, worker):
        other = Worker(scheduler=scheduler, name="other", lease_seconds=60)
        persistence, transition = scheduler.persistence, scheduler.persistence.transition_invocation
        early = []

        async def other_worker_is_faster(invocation_id, **changes):
            if changes["to_status"] is TaskState.QUEUED and not early:
                early.append(1)
                await scheduler.dispatcher.drain_outbox()
                message = await scheduler.queue.dequeue(
                    queues=["default"], timeout=30, lease_seconds=60
                )
                assert message.message.attempt == 1  # the retry, not a redelivery
                await other._process(message)
            return await transition(invocation_id, **changes)

        handle = await scheduler.enqueue(body)
        claimed = await scheduler.queue.dequeue(queues=["default"], timeout=30, lease_seconds=60)
        monkeypatch.setattr(persistence, "transition_invocation", other_worker_is_faster)
        await worker._process(claimed)
        assert early
        await worker.start()
        assert await handle.result(timeout=20) == "retried"
        assert len(starts) == 2


async def test_running_invocation_without_a_running_attempt_is_freed(new_backends):
    """An interrupted recovery of earlier versions left this state on Redis."""

    @task(name="crash.stranded")
    async def body() -> str:
        return "freed"

    async with running(new_backends(), body) as (scheduler, worker):
        persistence = scheduler.persistence
        handle = await scheduler.enqueue(body)
        await persistence.start_execution(
            ExecutionRecord(id="exe-dead", invocation_id=handle.id, attempt=1, fence=1)
        )
        await persistence.complete_execution("exe-dead", fence=1, status=ExecutionStatus.LOST)
        for status in (TaskState.CLAIMED, TaskState.RUNNING):
            assert await persistence.transition_invocation(
                handle.id,
                to_status=status,
                expected_from=frozenset({TaskState.QUEUED, TaskState.CLAIMED}),
            )
        await worker.start()
        assert await handle.result(timeout=20) == "freed"
