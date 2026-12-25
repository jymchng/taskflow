"""Contract suite for PersistenceBackend + CoordinationBackend + ResultStore."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)

from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.persistence.models import (
    DeadLetterRecord,
    ExecutionClaim,
    ExecutionRecord,
    ScheduleRecord,
    WorkerRecord,
)
from taskflow.results.protocols import ResultRecord

STACK_BACKENDS = [
    "memory",
    "sqlite",
    "redis",
    pytest.param("redis-live", marks=pytest.mark.redis),
    pytest.param("postgres", marks=pytest.mark.postgres),
]


@pytest.fixture
async def stack(request, tmp_path):
    param = request.param
    if param == "redis-live":
        from taskflow.backends.redis import (
            RedisCoordination,
            RedisPersistence,
            RedisResultStore,
        )

        async with live_redis_client() as (client, prefix):
            yield (
                RedisPersistence(client=client, prefix=prefix),
                RedisResultStore(client=client, prefix=prefix),
                RedisCoordination(client=client, prefix=prefix),
            )
        return
    if param == "memory":
        from taskflow.backends.memory import (
            MemoryCoordination,
            MemoryPersistence,
            MemoryResultStore,
        )

        stack = (MemoryPersistence(), MemoryResultStore(), MemoryCoordination())
    elif param == "sqlite":
        from taskflow.backends.sqlite import (
            SQLiteCoordination,
            SQLitePersistence,
            SQLiteResultStore,
        )

        path = tmp_path / "contract.sqlite3"
        stack = (SQLitePersistence(path), SQLiteResultStore(path), SQLiteCoordination(path))
    elif param == "redis":
        from taskflow.backends.redis import (
            RedisCoordination,
            RedisPersistence,
            RedisResultStore,
        )

        client = fake_redis_client()
        stack = (
            RedisPersistence(client=client),
            RedisResultStore(client=client),
            RedisCoordination(client=client),
        )
    elif param == "postgres":
        from taskflow.backends.postgres import (
            PostgresCoordination,
            PostgresPersistence,
            PostgresResultStore,
        )

        dsn = require_postgres()
        await reset_postgres(dsn)
        stack = (PostgresPersistence(dsn), PostgresResultStore(dsn), PostgresCoordination(dsn))
    else:
        raise ValueError(param)
    yield stack


def make_invocation(invocation_id: str, status: TaskState = TaskState.QUEUED) -> TaskInvocation:
    return TaskInvocation(
        id=invocation_id,
        task_name="demo.task",
        args=(1,),
        kwargs={"x": 2},
        queue="q",
        status=status,
        created_at=datetime.now(tz=UTC),
        tags=("alpha",),
        correlation_id="corr-1",
    )


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_invocation_roundtrip(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    invocation = make_invocation("i1")
    await persistence.save_invocation(invocation)
    loaded = await persistence.get_invocation("i1")
    assert loaded is not None
    assert loaded.task_name == "demo.task"
    assert loaded.args == (1,)
    assert loaded.kwargs == {"x": 2}
    assert loaded.status is TaskState.QUEUED
    assert loaded.tags == ("alpha",)


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_cas_transitions(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    await persistence.save_invocation(make_invocation("i2"))

    updated = await persistence.transition_invocation(
        "i2", to_status=TaskState.CLAIMED, expected_from=frozenset({TaskState.QUEUED}),
        worker_id="w1", attempts=1,
    )
    assert updated is not None and updated.status is TaskState.CLAIMED
    assert updated.worker_id == "w1"

    # wrong expected state -> None (lost race)
    stale = await persistence.transition_invocation(
        "i2", to_status=TaskState.RUNNING, expected_from=frozenset({TaskState.QUEUED})
    )
    assert stale is None

    ok = await persistence.transition_invocation(
        "i2", to_status=TaskState.SUCCEEDED, expected_from=frozenset({TaskState.CLAIMED}),
        finished_at=datetime.now(tz=UTC),
    )
    assert ok is not None and ok.status is TaskState.SUCCEEDED


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_execution_fence_rejects_stale_owner(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    await persistence.save_invocation(make_invocation("i3"))
    await persistence.start_execution(
        ExecutionRecord(id="e1", invocation_id="i3", attempt=1, fence=1,
                        started_at=datetime.now(tz=UTC))
    )
    completed = await persistence.complete_execution(
        "e1", fence=1, status=ExecutionStatus.SUCCEEDED, result_ref="i3",
        finished_at=datetime.now(tz=UTC),
    )
    assert completed is True
    # a stale fence (from a previous claim) must be rejected
    await persistence.start_execution(
        ExecutionRecord(id="e2", invocation_id="i3", attempt=2, fence=7,
                        started_at=datetime.now(tz=UTC))
    )
    stale_write = await persistence.complete_execution(
        "e2", fence=3, status=ExecutionStatus.SUCCEEDED, finished_at=datetime.now(tz=UTC),
    )
    assert stale_write is False
    history = await persistence.get_execution_history("i3")
    assert history.total == 2


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_schedule_claim_is_exclusive_and_releases(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    record = ScheduleRecord(
        id="s1", task_name="demo.task",
        trigger={"type": "interval", "every": 10},
        next_run_at=now - timedelta(seconds=1),
    )
    await persistence.save_schedule(record)

    claimed_a = await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-a", lease_seconds=60, limit=10
    )
    claimed_b = await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-b", lease_seconds=60, limit=10
    )
    assert len(claimed_a) == 1
    assert len(claimed_b) == 0  # locked by a

    released = await persistence.release_schedule_claim(
        "s1", scheduler_id="sched-a", next_run_at=now + timedelta(seconds=10),
        run_count=1, last_run_at=now,
    )
    assert released is True
    wrong_owner = await persistence.release_schedule_claim(
        "s1", scheduler_id="sched-a", next_run_at=now, run_count=2, last_run_at=now,
    )
    assert wrong_owner is False


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_expired_schedule_claim_is_stealable(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    record = ScheduleRecord(
        id="s2", task_name="demo.task",
        trigger={"type": "cron", "expression": "* * * * *"},
        next_run_at=now - timedelta(seconds=1),
    )
    await persistence.save_schedule(record)
    await persistence.claim_due_schedules(now=now, scheduler_id="dead-sched", lease_seconds=0.2, limit=5)
    await persistence.save_schedule(await persistence.get_schedule("s2"))  # persist lock state
    import asyncio

    await asyncio.sleep(0.3)
    reclaimed = await persistence.claim_due_schedules(
        now=datetime.now(tz=UTC), scheduler_id="live-sched", lease_seconds=60, limit=5
    )
    assert len(reclaimed) == 1
    assert reclaimed[0].locked_by == "live-sched"


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_idempotency_dedup(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    first = await persistence.insert_idempotent_invocation(
        make_invocation("idem-1"), key="k1", expires_at=now + timedelta(minutes=5)
    )
    assert first is None  # created
    duplicate = await persistence.insert_idempotent_invocation(
        make_invocation("idem-2"), key="k1", expires_at=now + timedelta(minutes=5)
    )
    assert duplicate is not None and duplicate.id == "idem-1"  # deduplicated
    assert await persistence.get_invocation("idem-2") is None


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_outbox_flow(stack):
    persistence, _results, _coord = stack
    if not persistence.capabilities().outbox:
        pytest.skip("backend has no outbox")
    await persistence.connect()
    from taskflow.core.messages import TaskMessage

    message = TaskMessage(id="om1", invocation_id="i9", task_name="demo.task", queue="q", payload=b"x")
    await persistence.save_invocation(make_invocation("i9"), dispatch=message)
    pending = await persistence.consume_outbox(limit=10)
    assert len(pending) == 1
    await persistence.mark_outbox_sent([pending[0].id])
    assert len(await persistence.consume_outbox(limit=10)) == 0


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_dead_letters(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    await persistence.save_dead_letter(
        DeadLetterRecord(id="d1", invocation_id="i1", task_name="demo.task", queue="q",
                         error="ValueError: boom", exc_type="ValueError", attempts=3,
                         created_at=datetime.now(tz=UTC))
    )
    page = await persistence.list_dead_letters()
    assert page.total == 1
    assert await persistence.resolve_dead_letter("d1", now=datetime.now(tz=UTC)) is True
    assert await persistence.resolve_dead_letter("d1", now=datetime.now(tz=UTC)) is False


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workers_and_lost_detection(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    await persistence.register_worker(
        WorkerRecord(id="w1", hostname="h", pid=1, status="running",
                     started_at=now, last_heartbeat=now - timedelta(seconds=999))
    )
    lost = await persistence.find_lost_workers(heartbeat_timeout=30.0, now=now)
    assert [w.id for w in lost] == ["w1"]
    assert await persistence.heartbeat_worker("w1", at=now, status="running")
    assert not await persistence.heartbeat_worker("ghost", at=now)


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflow_documents(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    document = {"definition": {"steps": []}, "state": {}, "status": "running"}
    await persistence.save_workflow_state("wf1", document)
    loaded = await persistence.get_workflow_state("wf1")
    assert loaded is not None and loaded["status"] == "running"
    page = await persistence.list_workflows(status="running")
    assert page.total >= 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_result_store(stack):
    _persistence, results, _coord = stack
    await results.connect()
    record = ResultRecord(
        invocation_id="r1", payload=b'{"value": 42}', format="json",
        result_type="return", created_at=datetime.now(tz=UTC),
        expires_at=datetime.now(tz=UTC) + timedelta(seconds=60),
    )
    await results.save_result(record)
    loaded = await results.get_result("r1")
    assert loaded is not None and loaded.payload == b'{"value": 42}'
    await results.delete_result("r1")
    assert await results.get_result("r1") is None


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_coordination_locks_with_fencing(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    token_a = await coordination.acquire_lock("leader", owner="a", ttl=5.0, now=now)
    assert token_a is not None and token_a.fence == 1
    token_b = await coordination.acquire_lock("leader", owner="b", ttl=5.0, now=now)
    assert token_b is None  # held
    # renew keeps ownership
    renewed = await coordination.renew_lock("leader", owner="a", fence=1, ttl=5.0, now=now)
    assert renewed is not None
    # wrong owner cannot release
    assert await coordination.release_lock("leader", owner="b", fence=1) is False
    assert await coordination.release_lock("leader", owner="a", fence=1) is True
    # next acquisition increments the fence (monotonic fencing tokens)
    token_c = await coordination.acquire_lock("leader", owner="b", ttl=5.0, now=now)
    assert token_c is not None and token_c.fence == 2


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_coordination_lock_expiry_steal(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    await coordination.acquire_lock("exp", owner="a", ttl=0.2, now=now)
    import asyncio

    await asyncio.sleep(0.3)
    stolen = await coordination.acquire_lock("exp", owner="b", ttl=5.0, now=await coordination.now())
    assert stolen is not None


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_coordination_counters(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    assert await coordination.incr_window_counter("rate", window=60.0, now=now) == 1
    assert await coordination.incr_window_counter("rate", window=60.0, now=now) == 2
    count = await coordination.record_and_count("slide", window=60.0, now=now)
    count = await coordination.record_and_count("slide", window=60.0, now=now)
    assert count == 2
    allowed, _wait = await coordination.token_bucket_take(
        "bucket", capacity=2, refill_rate=1.0, now=now, cost=2
    )
    assert allowed is True
    allowed2, _wait2 = await coordination.token_bucket_take(
        "bucket", capacity=2, refill_rate=1.0, now=now, cost=2
    )
    assert allowed2 is False


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_coordination_lease_sets(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    assert await coordination.lease_set_add("conc", "e1", ttl=60, now=now) is True
    assert await coordination.lease_set_add("conc", "e1", ttl=60, now=now) is False  # duplicate
    assert await coordination.lease_set_add("conc", "e2", ttl=60, now=now) is True
    assert await coordination.lease_set_count("conc", now=now) == 2
    assert await coordination.lease_set_has("conc", "e1", now=now)
    await coordination.lease_set_remove("conc", "e1")
    assert await coordination.lease_set_count("conc", now=now) == 1


async def _running_execution(persistence, *, expires_in: float, fence: int = 7) -> None:
    now = datetime.now(tz=UTC)
    await persistence.save_invocation(
        TaskInvocation(
            id="inv-lease", task_name="t", queue="q", status=TaskState.RUNNING, created_at=now
        )
    )
    await persistence.start_execution(
        ExecutionRecord(
            id="exe-lease",
            invocation_id="inv-lease",
            attempt=1,
            worker_id="w",
            started_at=now,
            fence=fence,
            lease_expires_at=now + timedelta(seconds=expires_in),
        )
    )


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_renewed_execution_lease_survives_recovery(stack):
    persistence, _, _ = stack
    await persistence.connect()
    await _running_execution(persistence, expires_in=-5)

    assert await persistence.renew_execution_lease("exe-lease", fence=7, lease_seconds=60)

    assert await persistence.requeue_expired_claims(now=datetime.now(tz=UTC), lease_seconds=0) == []
    record = await persistence.get_invocation("inv-lease")
    assert record.status is TaskState.RUNNING
    execution = (await persistence.get_execution_history("inv-lease")).items[0]
    remaining = (execution.lease_expires_at - datetime.now(tz=UTC)).total_seconds()
    assert 30 < remaining < 90


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_execution_lease_renewal_is_refused_without_ownership(stack):
    persistence, _, _ = stack
    await persistence.connect()
    await _running_execution(persistence, expires_in=-5)

    assert not await persistence.renew_execution_lease("missing", fence=7, lease_seconds=60)
    assert not await persistence.renew_execution_lease("exe-lease", fence=6, lease_seconds=60)
    # Neither refusal extended the lease: recovery still takes the claim.
    lost = await persistence.requeue_expired_claims(now=datetime.now(tz=UTC), lease_seconds=0)
    assert [item.id for item in lost] == ["exe-lease"]
    # Once lost, the right fence no longer helps.
    assert not await persistence.renew_execution_lease("exe-lease", fence=7, lease_seconds=60)
    execution = (await persistence.get_execution_history("inv-lease")).items[0]
    assert execution.status is ExecutionStatus.LOST


async def test_redis_recovery_does_not_expire_a_lease_renewed_meanwhile(monkeypatch):
    """Recovery reads, then marks: a renewal in between must win."""
    from taskflow.backends.redis import RedisPersistence

    client = fake_redis_client()
    persistence = RedisPersistence(client=client)
    await persistence.connect()
    await _running_execution(persistence, expires_in=-5)
    read = client.hgetall

    async def renewed_after_read(key):
        mapping = await read(key)
        assert await persistence.renew_execution_lease("exe-lease", fence=7, lease_seconds=60)
        return mapping

    monkeypatch.setattr(client, "hgetall", renewed_after_read)
    assert await persistence.requeue_expired_claims(now=datetime.now(tz=UTC), lease_seconds=0) == []
    monkeypatch.undo()
    assert (await persistence.get_invocation("inv-lease")).status is TaskState.RUNNING


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_owned_transition_requires_the_running_execution(stack):
    persistence, _, _ = stack
    await persistence.connect()
    assert persistence.capabilities().fenced_transitions
    await _running_execution(persistence, expires_in=-5)

    async def succeed(execution_id: str, fence: int):
        return await persistence.transition_invocation(
            "inv-lease",
            to_status=TaskState.SUCCEEDED,
            expected_from=frozenset({TaskState.RUNNING, TaskState.QUEUED}),
            owner=ExecutionClaim(execution_id, fence),
        )

    assert await succeed("missing", 7) is None
    assert await succeed("exe-lease", 6) is None
    assert (await persistence.get_invocation("inv-lease")).status is TaskState.RUNNING
    # Recovery ends the claim even though the status is still an expected one.
    await persistence.requeue_expired_claims(now=datetime.now(tz=UTC), lease_seconds=0)
    assert await succeed("exe-lease", 7) is None
    assert (await persistence.get_invocation("inv-lease")).status is TaskState.QUEUED


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_owned_transition_succeeds_for_the_owner(stack):
    persistence, _, _ = stack
    await persistence.connect()
    await _running_execution(persistence, expires_in=60)
    owner = ExecutionClaim("exe-lease", 7)
    wrong_state = await persistence.transition_invocation(
        "inv-lease",
        to_status=TaskState.SUCCEEDED,
        expected_from=frozenset({TaskState.CLAIMED}),
        owner=owner,
    )
    assert wrong_state is None
    updated = await persistence.transition_invocation(
        "inv-lease",
        to_status=TaskState.SUCCEEDED,
        expected_from=frozenset({TaskState.RUNNING}),
        owner=owner,
    )
    assert updated is not None and updated.status is TaskState.SUCCEEDED


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_starting_an_execution_ends_earlier_claims(stack):
    persistence, _, _ = stack
    await persistence.connect()
    await _running_execution(persistence, expires_in=60)

    def successor(number: int) -> ExecutionRecord:
        now = datetime.now(tz=UTC)
        return ExecutionRecord(
            id=f"exe-{number}",
            invocation_id="inv-lease",
            attempt=1,
            started_at=now,
            fence=number,
            lease_expires_at=now + timedelta(seconds=60),
        )

    await asyncio.gather(*(persistence.start_execution(successor(n)) for n in range(10, 18)))

    history = (await persistence.get_execution_history("inv-lease")).items
    assert len(history) == 9
    running = [item for item in history if item.status is ExecutionStatus.RUNNING]
    assert len(running) == 1 and running[0].id != "exe-lease"
    assert {item.status for item in history if item is not running[0]} == {ExecutionStatus.LOST}
    assert not await persistence.renew_execution_lease("exe-lease", fence=7, lease_seconds=60)
