"""A worker dying while it settles a failed attempt must not strand the task.

Each scenario runs once per backend call the worker makes after the task body
ended, and the worker dies just before that call. A second worker must then
bring the invocation to the same end (#251, #252), with exactly one dead letter
if it failed finally (#354). A cancel at any of these moments must last (#353).
"""

import asyncio
import contextlib
import inspect
import sys
import uuid
from contextvars import ContextVar
from datetime import timedelta

import pytest
from tests.contract.services import fake_redis_client, require_postgres, require_redis
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, task
from taskflow._utils import new_id, utcnow
from taskflow.backends import memory, redis, sqlite
from taskflow.core.states import ExecutionStatus, TaskState, terminal_states
from taskflow.dispatcher.dispatcher import Dispatcher
from taskflow.exceptions import TaskExecutionError, TaskTimeoutError
from taskflow.persistence.models import ExecutionRecord
from taskflow.worker.worker import Worker

_finalizing: ContextVar[bool] = ContextVar("finalizing", default=False)


class Crash(Exception):
    """The simulated death of the worker process."""


class Process:
    """Counts the backend calls of a finalizing worker, and dies at one."""

    def __init__(self, dies_before: int, instead=None) -> None:
        self.dies_before = dies_before
        self.instead = instead  # awaited at that moment rather than dying
        self.calls: list[str] = []
        self.dead = False

    async def spend(self, call: str) -> None:
        if not self.dead and _finalizing.get():
            self.calls.append(call)
            if len(self.calls) > self.dies_before:
                if self.instead is None:
                    self.dead = True
                elif len(self.calls) == self.dies_before + 1:
                    await self.instead()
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
            await self._process.spend(name)
            return await value(*args, **kwargs)

        return call


@pytest.fixture(autouse=True)
def short_waits(monkeypatch):
    monkeypatch.setattr(sys.modules[Dispatcher.__module__], "_OUTBOX_LEASE_SECONDS", 2.0)
    monkeypatch.setattr(sys.modules[Worker.__module__], "_MAX_DEFER_SECONDS", 0.05)


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
def new_backends(request, tmp_path):
    """Builds the four backends over a store of their own."""
    stores: list[str] = []

    def build():
        options = {}
        if request.param == "memory":
            classes = (memory.MemoryQueue, memory.MemoryPersistence)
            classes += (memory.MemoryResultStore, memory.MemoryCoordination)
            made = [cls() for cls in classes]
        elif request.param == "sqlite":
            path = tmp_path / f"{new_id('db')}.sqlite3"
            classes = (sqlite.SQLiteQueue, sqlite.SQLitePersistence)
            classes += (sqlite.SQLiteResultStore, sqlite.SQLiteCoordination)
            made = [cls(path) for cls in classes]
        elif request.param == "postgres":
            from taskflow.backends import postgres

            stores.append(f"tf_{uuid.uuid4().hex}")
            postgres_command(f"CREATE SCHEMA {stores[-1]}")
            url = require_postgres()
            url += ("&" if "?" in url else "?") + f"options=-csearch_path%3D{stores[-1]}"
            classes = (postgres.PostgresQueue, postgres.PostgresPersistence)
            classes += (postgres.PostgresResultStore, postgres.PostgresCoordination)
            made = [cls(url, pool_size=2) for cls in classes]
        else:
            classes = (redis.RedisQueue, redis.RedisPersistence)
            classes += (redis.RedisResultStore, redis.RedisCoordination)
            if request.param == "redis":
                client = fake_redis_client()
            else:
                import redis.asyncio as aioredis

                client = aioredis.from_url(require_redis(), decode_responses=True)
                stores.append(f"tf-crash-{uuid.uuid4().hex}")
                options["prefix"] = stores[-1]
            made = [cls(client=client, **options) for cls in classes]
        return dict(zip(("queue", "persistence", "results", "coordination"), made, strict=True))

    yield build
    for store in stores:
        if request.param == "postgres":
            postgres_command(f"DROP SCHEMA {store} CASCADE")
        else:
            import redis as sync_redis

            with sync_redis.Redis.from_url(require_redis()) as client:
                if keys := list(client.scan_iter(match=f"{store}:*")):
                    client.delete(*keys)


def postgres_command(statement: str) -> None:
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(require_postgres(), autocommit=True) as connection:
        connection.execute(statement)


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


async def dead_letters(scheduler, invocation_id: str) -> list:
    page = await scheduler.list_dead_letters(limit=100, archived=None)
    return [letter for letter in page.items if letter.invocation_id == invocation_id]


async def nothing_left_to_deliver(backends) -> None:
    finished = terminal_states() | {TaskState.FAILED, TaskState.TIMED_OUT}
    unfinished = [state for state in TaskState if state not in finished]
    left = None
    try:
        async with asyncio.timeout(20):
            while True:
                stats = await backends["queue"].stats("default")
                left = [stats, await backends["persistence"].count_unsent_outbox()]
                # Redis stats are not a snapshot: a message on its way back from
                # an expired lease can be in none of the counts.
                left.append(await backends["persistence"].count_by_status(unfinished))
                counts = (stats.ready, stats.delayed, stats.in_flight, left[1])
                if not any((*counts, *left[2].values())):
                    return
                await asyncio.sleep(0.02)
    except TimeoutError:
        raise AssertionError(f"still to deliver: {left}") from None


async def settle_with_crash(backends, body, dies_before: int, **options):
    """Run *body* on a worker that dies, then on a second one.

    Returns the finished handle's status, its result or error, its dead letters
    and the calls the first worker made. The last call is the one it died at,
    unless it survived.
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
            await nothing_left_to_deliver(backends)
            letters = await dead_letters(second, handle.id)
            return await handle.status(), result, letters, process.calls


async def every_crash_point(new_backends, make_body, expected, **options) -> list[str]:
    """Returns the calls of a worker that survives finalizing."""

    async def settle(point: int):
        return await settle_with_crash(new_backends(), make_body(), point, **options)

    survived = await settle(1000)
    points = len(survived[-1])
    assert 0 < points < 1000
    outcomes = [survived, *await asyncio.gather(*map(settle, range(points)))]
    stranded = [
        f"died at {calls}: {status}, {result!r}, {letters}"
        for status, result, letters, calls in outcomes
        if not expected(status, result, letters)
    ]
    assert not stranded, "\n".join(stranded)
    return survived[-1]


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

    def expected(status, result, letters) -> bool:
        return (status, result, letters) == (TaskState.SUCCEEDED, "recovered", [])

    # Without an engine of its own, the worker's scheduler enqueues directly.
    calls = await every_crash_point(new_backends, make_body, expected, engine_enabled=outbox)
    assert calls[-1] == "acknowledge"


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

    def expected(status, result, letters) -> bool:
        if [letter.classification for letter in letters] != ["exhausted"]:
            return False
        if timed_out:
            return status is TaskState.TIMED_OUT and isinstance(result, TaskTimeoutError)
        return status is TaskState.FAILED and isinstance(result, TaskExecutionError)

    calls = await every_crash_point(new_backends, make_body, expected)
    assert calls[-1] == "acknowledge"


async def test_retry_message_arriving_before_the_record_is_queued(new_backends, monkeypatch):
    """Another worker can receive the retry while its owner is about to requeue."""
    starts = []

    @task(name="crash.early_message", retries=3, retry_delay=0)
    async def body() -> str:
        starts.append(1)
        if len(starts) == 1:
            raise ValueError("boom")
        return "retried"

    # Without an engine the retry is enqueued directly, before the record moves.
    async with running(new_backends(), body, engine_enabled=False) as (scheduler, worker):
        other = Worker(scheduler=scheduler, name="other", lease_seconds=60)
        persistence, transition = scheduler.persistence, scheduler.persistence.transition_invocation
        early = []

        async def other_worker_is_faster(invocation_id, **changes):
            if changes["to_status"] is TaskState.QUEUED and not early:
                early.append(1)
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


@pytest.mark.parametrize("outbox", [True, False], ids=["outbox", "direct"])
async def test_cancel_during_a_retry_lasts(new_backends, outbox):
    async def cancel_before(point: int):
        """Whether the cancel took effect, the final state, starts and calls."""
        starts, backends = [], new_backends()

        @task(name="crash.cancelled", retries=4, retry_delay=0)
        async def body() -> None:
            starts.append(1)
            if len(starts) == 1:
                raise ValueError("boom")

        cancelled = []
        async with running(backends, body) as (other, survivor):
            handle = None

            async def cancel():
                await handle.cancel()
                cancelled.append(await handle.status() is TaskState.CANCELLED)

            process = Process(point, instead=cancel)
            connections = {name: Connection(b, process) for name, b in backends.items()}
            first = Scheduler(
                config=fast_config(builtin_worker=False, engine_enabled=outbox), **connections
            )
            first.register(body)
            await first.start()
            worker = Worker(scheduler=first, lease_seconds=60)
            finalize = worker._finalize

            async def finalizing(*args):
                token = _finalizing.set(True)
                try:
                    await finalize(*args)
                finally:
                    _finalizing.reset(token)

            worker._finalize = finalizing
            handle = await other.enqueue(body)
            claimed = None
            while claimed is None:
                claimed = await backends["queue"].dequeue(
                    queues=["default"], timeout=1, lease_seconds=60
                )
            await worker._process(claimed)
            await survivor.start()
            await nothing_left_to_deliver(backends)
            status = await handle.status()
            if first._engine is not None:
                await first._engine.stop()
            return any(cancelled), status, len(starts), process.calls

    survived = await cancel_before(1000)
    assert survived[:3] == (False, TaskState.SUCCEEDED, 2)
    outcomes = await asyncio.gather(*map(cancel_before, range(len(survived[-1]))))
    assert sum(cancelled for cancelled, *_ in outcomes) >= 2
    undone = [
        f"cancelled at {calls[: point + 1]}: {status}, started {starts} times"
        for point, (cancelled, status, starts, calls) in enumerate(outcomes)
        if cancelled and (status, starts) != (TaskState.CANCELLED, 1)
    ]
    assert not undone, "\n".join(undone)


@pytest.mark.parametrize("reason", ["unknown_task", "queue_wait_timeout"])
async def test_task_that_never_starts_gets_one_dead_letter(new_backends, reason):
    waits = 0.001 if reason == "queue_wait_timeout" else None

    @task(name="crash.never_starts", queue_wait_timeout=waits)
    async def body() -> None: ...

    @task(name="crash.other")
    async def other() -> None: ...

    async def settle(point: int):
        backends, process = new_backends(), Process(point)
        connections = {name: Connection(backend, process) for name, backend in backends.items()}
        known = other if reason == "unknown_task" else body
        async with running(backends, body) as (submitter, _worker):
            handle = await submitter.enqueue(body)
            await asyncio.sleep(0.01)  # longer than it may wait
            claimed = None
            while claimed is None:
                claimed = await backends["queue"].dequeue(
                    queues=["default"], timeout=1, lease_seconds=2
                )
            scheduler = Scheduler(config=fast_config(builtin_worker=False), **connections)
            scheduler.register(known)
            await scheduler.start()
            token = _finalizing.set(True)
            with contextlib.suppress(Crash):
                await Worker(scheduler=scheduler, lease_seconds=60)._process(claimed)
            _finalizing.reset(token)
            # The message comes back when its lease of 2 seconds runs out.
            second = Scheduler(config=fast_config(builtin_worker=False), **backends)
            second.register(known)
            await second.start()
            survivor = Worker(scheduler=second, lease_seconds=2, poll_timeout=0.02)
            await survivor.start()
            await nothing_left_to_deliver(backends)
            status, letters = await handle.status(), await dead_letters(submitter, handle.id)
            await survivor.stop(grace=0)
            for started in (scheduler, second):  # the backends are still in use
                await started._engine.stop()
            return status, [letter.classification for letter in letters], process.calls

    survived = await settle(1000)
    assert survived[-1][-1] in ("acknowledge", "save_dead_letter")
    outcomes = [survived, *await asyncio.gather(*map(settle, range(len(survived[-1]))))]
    status = TaskState.FAILED if reason == "unknown_task" else TaskState.TIMED_OUT
    wrong = [f"died at {o[-1]}: {o[:2]}" for o in outcomes if o[:2] != (status, [reason])]
    assert not wrong, "\n".join(wrong)


@pytest.mark.parametrize("outbox", [True, False])
async def test_one_off_cancelled_as_it_fires_does_not_run(new_backends, outbox):
    """The engine has read the scheduled run, and is about to queue it."""
    starts, cancelled = [], []

    @task(name="crash.one_off")
    async def body() -> None:
        starts.append(1)

    backends = new_backends()
    async with running(backends, body) as (scheduler, worker):
        scheduler._outbox_dispatch = outbox
        await scheduler._engine.stop()  # only the tick below fires
        run_at = utcnow() + timedelta(seconds=0.05)
        handle = await scheduler.schedule_once(body, run_at=run_at)
        submit = scheduler._engine._submit

        async def cancel_first(invocation, message):
            cancelled.append(await handle.cancel())
            await submit(invocation, message)

        scheduler._engine._submit = cancel_first
        async with asyncio.timeout(20):
            while not cancelled:
                await asyncio.sleep(0.02)
                await scheduler._engine.tick_once()
        assert cancelled == [True]
        await scheduler.dispatcher.drain_outbox()
        await worker.start()
        await nothing_left_to_deliver(backends)
        assert (await handle.status(), starts) == (TaskState.CANCELLED, [])
