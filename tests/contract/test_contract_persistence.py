"""Contract suite for PersistenceBackend + CoordinationBackend + ResultStore."""

import asyncio
import dataclasses
import json
from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)
from tests.fixtures.typed_args import TYPED_VALUES, describe

from taskflow.checkpoints import CheckpointManager
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import TaskMessage
from taskflow.core.states import ExecutionStatus, ScheduleStatus, TaskState
from taskflow.dispatcher.dispatcher import _message_from_json
from taskflow.exceptions import BackendUnavailableError
from taskflow.persistence.models import (
    DeadLetterRecord,
    EventRecord,
    ExecutionClaim,
    ExecutionRecord,
    ScheduleRecord,
    WorkerRecord,
)
from taskflow.persistence.protocols import InvocationFilter
from taskflow.results.protocols import ResultRecord
from taskflow.scheduler.engine import SchedulerEngine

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
    for backend in stack:
        await backend.close()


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


@pytest.mark.parametrize("write", ["save", "idempotent"])
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_invocation_arguments_keep_their_types(stack, write):
    persistence, _results, _coord = stack
    await persistence.connect()
    args = tuple(TYPED_VALUES.values())
    invocation = make_invocation("typed").copy_with(args=args, kwargs=dict(TYPED_VALUES))
    if write == "save":
        await persistence.save_invocation(invocation)
    else:
        assert await persistence.insert_idempotent_invocation(
            invocation, key="k", expires_at=datetime.now(tz=UTC) + timedelta(hours=1)
        ) is None

    loaded = await persistence.get_invocation("typed")
    assert describe(loaded.args) == describe(args)
    assert describe(loaded.kwargs) == describe(TYPED_VALUES)

    # A state change and a second save of the loaded record keep them too.
    changed = await persistence.transition_invocation(
        "typed", to_status=TaskState.RUNNING, expected_from=frozenset({TaskState.QUEUED})
    )
    await persistence.save_invocation(changed)
    loaded = await persistence.get_invocation("typed")
    assert describe(loaded.args) == describe(args)
    assert describe(loaded.kwargs) == describe(TYPED_VALUES)

    await persistence.save_invocation(loaded.copy_with(args=(), kwargs={"x": "plain"}))
    loaded = await persistence.get_invocation("typed")
    assert (loaded.args, loaded.kwargs) == ((), {"x": "plain"})


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_schedule_arguments_keep_their_types(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    record = _due_schedule("typed", now - timedelta(seconds=1))
    record.args = tuple(TYPED_VALUES.values())
    record.kwargs = dict(TYPED_VALUES)
    await persistence.save_schedule(record)

    loaded = await persistence.get_schedule("typed")
    listed = (await persistence.list_schedules()).items[0]
    claimed = (
        await persistence.claim_due_schedules(
            now=now, scheduler_id="sched-a", lease_seconds=60, limit=5
        )
    )[0]
    for found in (loaded, listed, claimed):
        assert describe(found.args) == describe(tuple(TYPED_VALUES.values()))
        assert describe(found.kwargs) == describe(TYPED_VALUES)


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_compare_and_save_keeps_schedule_argument_types(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    record = _due_schedule("typed", datetime.now(tz=UTC))
    record.args = tuple(TYPED_VALUES.values())
    record.kwargs = dict(TYPED_VALUES)
    assert await persistence.compare_and_save_schedule(record, expected_revision=None)
    for _ in ("inserted", "updated"):
        loaded = await persistence.get_schedule("typed")
        assert describe(loaded.args) == describe(record.args)
        assert describe(loaded.kwargs) == describe(TYPED_VALUES)
        assert await persistence.compare_and_save_schedule(loaded, expected_revision=loaded.revision)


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
    await asyncio.sleep(0.3)
    reclaimed = await persistence.claim_due_schedules(
        now=datetime.now(tz=UTC), scheduler_id="live-sched", lease_seconds=60, limit=5
    )
    assert len(reclaimed) == 1
    assert reclaimed[0].locked_by == "live-sched"


def _due_schedule(schedule_id: str, due: datetime) -> ScheduleRecord:
    return ScheduleRecord(
        id=schedule_id, task_name="demo.task",
        trigger={"type": "interval", "every": 10},
        next_run_at=due,
    )


@pytest.mark.parametrize("blocked_by", ["paused", "disabled", "completed", "locked"])
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_unclaimable_schedules_do_not_starve_due_ones(stack, blocked_by):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    for index in range(5):
        await persistence.save_schedule(_due_schedule(f"old-{index}", now - timedelta(hours=1)))
    if blocked_by in ("completed", "locked"):
        claimed = await persistence.claim_due_schedules(
            now=now, scheduler_id="sched-a", lease_seconds=60, limit=5
        )
        assert len(claimed) == 5
    for index in range(5):
        if blocked_by == "completed":
            assert await persistence.release_schedule_claim(
                f"old-{index}", scheduler_id="sched-a", next_run_at=now - timedelta(minutes=30),
                run_count=1, last_run_at=now, status=ScheduleStatus.COMPLETED,
            )
        elif blocked_by != "locked":
            assert await persistence.update_schedule_status(
                f"old-{index}", ScheduleStatus(blocked_by)
            )
    await persistence.save_schedule(_due_schedule("live", now - timedelta(seconds=1)))

    claimed = await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-b", lease_seconds=60, limit=3
    )
    assert [record.id for record in claimed] == ["live"]


@pytest.mark.parametrize("resume_with", ["status", "save"])
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_resumed_schedule_is_claimable_again(stack, resume_with):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    await persistence.save_schedule(_due_schedule("s", now - timedelta(seconds=5)))
    await persistence.update_schedule_status("s", ScheduleStatus.PAUSED)
    assert await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-a", lease_seconds=60, limit=5
    ) == []

    if resume_with == "status":
        await persistence.update_schedule_status("s", ScheduleStatus.ACTIVE)
    else:
        record = await persistence.get_schedule("s")
        record.status = ScheduleStatus.ACTIVE
        await persistence.save_schedule(record)
    claimed = await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-a", lease_seconds=60, limit=5
    )
    assert [record.id for record in claimed] == ["s"]


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_stale_release_after_pause_and_resume_is_rejected(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    await persistence.save_schedule(_due_schedule("s", now - timedelta(seconds=5)))
    [claimed] = await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-a", lease_seconds=3600, limit=5
    )
    await persistence.update_schedule_status("s", ScheduleStatus.PAUSED)
    await persistence.update_schedule_status("s", ScheduleStatus.ACTIVE)
    assert not await persistence.release_schedule_claim(
        "s", scheduler_id="sched-a", next_run_at=now + timedelta(hours=1), run_count=1,
        last_run_at=now, expected_revision=claimed.revision,
    )
    # Still leased, so not claimable; lease expiry then recovers it.
    assert await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-b", lease_seconds=60, limit=5
    ) == []
    leased = dataclasses.replace(await persistence.get_schedule("s"))
    leased.lease_expires_at = now - timedelta(seconds=1)  # ended, without waiting for it
    await persistence.save_schedule(leased)
    recovered = await persistence.claim_due_schedules(
        now=datetime.now(tz=UTC), scheduler_id="sched-b", lease_seconds=60, limit=5
    )
    assert [record.id for record in recovered] == ["s"]


@pytest.mark.parametrize(
    "stack", ["redis", pytest.param("redis-live", marks=pytest.mark.redis)], indirect=True
)
async def test_redis_polluted_due_set_drains_in_bounded_steps(stack, monkeypatch):
    """Entries left by older releases are dropped without manual repair."""
    from taskflow.backends import redis as redis_backend

    monkeypatch.setattr(redis_backend, "_CLAIM_SCAN_BUDGET", 10, raising=False)
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    due_key = persistence.key("sch", "due")
    for index in range(30):
        record = _due_schedule(f"old-{index}", now - timedelta(hours=1))
        record.status = ScheduleStatus.COMPLETED
        await persistence.save_schedule(record)
        await persistence.client.zadd(due_key, {record.id: record.next_run_at.timestamp()})
    await persistence.client.zadd(due_key, {"deleted": 1.0})
    await persistence.save_schedule(_due_schedule("live", now - timedelta(seconds=1)))

    removed_per_call = []
    original = persistence._eval

    async def counting_eval(script, *args):
        before = await persistence.client.zcard(due_key)
        result = await original(script, *args)
        removed_per_call.append(before - await persistence.client.zcard(due_key))
        return result

    monkeypatch.setattr(persistence, "_eval", counting_eval)
    claimed = await persistence.claim_due_schedules(
        now=now, scheduler_id="sched-a", lease_seconds=60, limit=2
    )
    assert [record.id for record in claimed] == ["live"]
    assert await persistence.client.zrange(due_key, 0, -1) == ["live"]
    assert removed_per_call == [12, 12, 7]  # at most budget + limit per script call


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
async def test_expired_idempotency_key_is_reserved_again(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    now = datetime.now(tz=UTC)
    assert await persistence.insert_idempotent_invocation(
        make_invocation("idem-old"), key="k", expires_at=now + timedelta(seconds=1)
    ) is None
    await asyncio.sleep(1.2)
    assert await persistence.get_idempotent_invocation("k") is None

    # No cleanup ran in between: the expired entry itself must be replaced.
    later = datetime.now(tz=UTC) + timedelta(minutes=5)
    assert await persistence.insert_idempotent_invocation(
        make_invocation("idem-new"), key="k", expires_at=later
    ) is None
    assert (await persistence.get_invocation("idem-new")) is not None
    assert (await persistence.get_idempotent_invocation("k")).id == "idem-new"
    duplicate = await persistence.insert_idempotent_invocation(
        make_invocation("idem-dup"), key="k", expires_at=later
    )
    assert duplicate is not None and duplicate.id == "idem-new"
    assert await persistence.get_invocation("idem-dup") is None


@pytest.mark.parametrize("expired", [False, True], ids=["new-key", "expired-key"])
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_concurrent_idempotent_inserts_have_one_winner(stack, expired):
    persistence, _results, _coord = stack
    await persistence.connect()
    keys = [f"k{index}" for index in range(5)]
    if expired:
        for key in keys:
            await persistence.insert_idempotent_invocation(
                make_invocation(f"old-{key}"), key=key,
                expires_at=datetime.now(tz=UTC) + timedelta(seconds=1),
            )
        await asyncio.sleep(1.2)
    expires_at = datetime.now(tz=UTC) + timedelta(minutes=5)

    async def reserve(key: str, caller: int):
        invocation = make_invocation(f"{key}-caller-{caller}")
        existing = await persistence.insert_idempotent_invocation(
            invocation, key=key, expires_at=expires_at
        )
        return key, invocation.id, existing.id if existing is not None else None

    outcomes = await asyncio.gather(*(reserve(key, n) for key in keys for n in range(4)))
    for key in keys:
        mine = [(own, existing) for k, own, existing in outcomes if k == key]
        winners = [own for own, existing in mine if existing is None]
        assert len(winners) == 1
        assert {existing for _own, existing in mine if existing is not None} == {winners[0]}
        assert (await persistence.get_idempotent_invocation(key)).id == winners[0]
        for own, existing in mine:
            assert (await persistence.get_invocation(own) is None) == (existing is not None)


@pytest.mark.parametrize(
    "stack", ["redis", pytest.param("redis-live", marks=pytest.mark.redis)], indirect=True
)
async def test_redis_reservation_and_record_are_written_together(stack, monkeypatch):
    persistence, _results, _coord = stack
    await persistence.connect()
    save = persistence.save_invocation

    async def slow_save(invocation, **kwargs):
        await asyncio.sleep(0.2)
        await save(invocation, **kwargs)

    # A slow separate save would leave a reserved key without its record.
    monkeypatch.setattr(persistence, "save_invocation", slow_save)
    expires_at = datetime.now(tz=UTC) + timedelta(minutes=5)
    results = await asyncio.gather(*(
        persistence.insert_idempotent_invocation(
            make_invocation(f"caller-{n}"), key="k", expires_at=expires_at
        )
        for n in range(2)
    ))
    assert sum(existing is None for existing in results) == 1
    listed = await persistence.list_invocations(InvocationFilter(status=TaskState.QUEUED))
    assert listed.total == 1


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


async def _store_without_revision(persistence, workflow_id: str) -> None:
    """Rewrite a stored workflow the way versions before revisions wrote it."""
    document = await persistence.get_workflow_state(workflow_id)
    document.pop("revision")
    kind = type(persistence).__name__
    if kind == "MemoryPersistence":
        persistence._workflows[workflow_id].revision = 0
    elif kind == "SQLitePersistence":
        persistence._db.execute(
            "UPDATE workflows SET document_json=? WHERE id=?", (json.dumps(document), workflow_id)
        )
    elif kind == "RedisPersistence":
        await persistence.client.set(persistence.key("wf", workflow_id), json.dumps(document))
    else:
        await persistence._execute(
            "UPDATE tf_workflows SET document_json=%s::jsonb WHERE id=%s",
            (json.dumps(document), workflow_id),
        )


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflow_saves_are_compare_and_set(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    save = persistence.save_workflow_state
    document = {
        "id": "wf1", "definition": {"steps": []}, "state": {"steps": {}, "n": None}, "status": "running",
    }
    # A compare-and-set never creates; the unconditional save does.
    assert await save("wf1", document, expected_revision=0) is False
    assert await persistence.get_workflow_state("wf1") is None
    assert await save("wf1", document) is True
    assert await persistence.get_workflow_state("wf1") == {**document, "revision": 1}

    def attempt(n):
        return save("wf1", {**document, "state": {"steps": {}, "n": n}}, expected_revision=1)

    outcomes = await asyncio.gather(*(attempt(n) for n in range(8)))
    assert sorted(outcomes) == [False] * 7 + [True]
    loaded = await persistence.get_workflow_state("wf1")
    assert loaded["revision"] == 2
    assert loaded["state"] == {"steps": {}, "n": outcomes.index(True)}  # losers wrote nothing

    # An unconditional save also invalidates what others have read.
    assert await save("wf1", document) is True
    assert await save("wf1", document, expected_revision=2) is False
    assert (await persistence.get_workflow_state("wf1"))["revision"] == 3

    # Editing a loaded document changes nothing until it is saved.
    loaded = await persistence.get_workflow_state("wf1")
    loaded["definition"]["steps"].append("draft")
    assert (await persistence.get_workflow_state("wf1"))["definition"] == {"steps": []}


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflow_stored_without_revision_counts_as_zero(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    document = {"id": "wf1", "definition": {"steps": []}, "state": {}, "status": "running"}
    await persistence.save_workflow_state("wf1", document)
    await _store_without_revision(persistence, "wf1")
    assert await persistence.save_workflow_state("wf1", document, expected_revision=1) is False
    assert await persistence.save_workflow_state("wf1", document, expected_revision=0) is True
    assert (await persistence.get_workflow_state("wf1"))["revision"] == 1
    await _store_without_revision(persistence, "wf1")
    assert await persistence.save_workflow_state("wf1", document) is True
    assert (await persistence.get_workflow_state("wf1"))["revision"] == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflow_is_listed_under_its_current_status_only(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    document = {"id": "wf1", "definition": {"steps": []}, "state": {}, "status": "running"}
    await persistence.save_workflow_state("wf1", document)
    finished = {**document, "status": "completed"}
    assert await persistence.save_workflow_state("wf1", finished, expected_revision=1)
    assert (await persistence.list_workflows(status="running")).total == 0
    assert (await persistence.list_workflows(status="completed")).total == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflow_list_returns_documents(stack):
    """Listed items are the plain documents ``get_workflow_state`` returns."""
    persistence, _results, _coord = stack
    await persistence.connect()
    documents = {
        workflow_id: {
            "id": workflow_id,
            "definition": {"name": "flow", "version": 1, "steps": []},
            "state": {"steps": {"a": {"status": "succeeded"}}},
            "status": status,
        }
        for workflow_id, status in (("wf1", "running"), ("wf2", "completed"))
    }
    for workflow_id, document in documents.items():
        await persistence.save_workflow_state(workflow_id, document)
        document["revision"] = 1  # added by the first save

    page = await persistence.list_workflows()
    assert page.total == 2
    assert [type(item) for item in page.items] == [dict, dict]
    assert {item["id"]: item for item in page.items} == documents
    for item in page.items:
        assert item == await persistence.get_workflow_state(item["id"])

    filtered = await persistence.list_workflows(status="completed")
    assert (filtered.total, list(filtered.items)) == (1, [documents["wf2"]])


async def _list_all(persistence, status: str | None = None, limit: int = 7) -> list[str]:
    """Workflow ids collected page by page."""
    seen: list[str] = []
    while True:
        page = await persistence.list_workflows(status=status, limit=limit, offset=len(seen))
        seen += [item["id"] for item in page.items]
        if not page.items:
            assert page.total == len(seen)
            return seen


async def _save_workflows(persistence, ids: list[str], *, pause: float = 0.0) -> None:
    for workflow_id in ids:
        document = {"id": workflow_id, "definition": {}, "state": {}, "status": "running"}
        await persistence.save_workflow_state(workflow_id, document)
        await asyncio.sleep(pause)


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflows_are_listed_newest_first_in_stable_pages(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    ids = [f"wf{(index * 7) % 20:02}" for index in range(20)]  # not in creation order
    await _save_workflows(persistence, ids, pause=0.005)
    # A later save changes neither the position nor the creation time.
    for workflow_id in (ids[0], ids[9]):
        document = await persistence.get_workflow_state(workflow_id)
        await persistence.save_workflow_state(workflow_id, {**document, "status": "completed"})

    assert await _list_all(persistence) == ids[::-1]
    running = [i for i in reversed(ids) if i not in (ids[0], ids[9])]
    assert await _list_all(persistence, "running") == running
    assert await _list_all(persistence, "completed") == [ids[9], ids[0]]


@pytest.mark.parametrize("stack", STACK_BACKENDS[1:], indirect=True)
async def test_workflows_created_at_the_same_time_keep_their_order(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    ids = [f"wf{(index * 7) % 20:02}" for index in range(20)]
    await _save_workflows(persistence, ids)
    if hasattr(persistence, "client"):
        created = persistence.key("wf", "created")
        await persistence.client.zadd(created, dict.fromkeys(ids, 1.0))
    elif hasattr(persistence, "_db"):
        await persistence._db.run(
            lambda: persistence._db.execute("UPDATE workflows SET created_at=1")
        )
    else:
        await persistence._execute("UPDATE tf_workflows SET created_at=1")
    assert await _list_all(persistence) == sorted(ids, reverse=True)
    document = await persistence.get_workflow_state("wf05")
    await persistence.save_workflow_state("wf05", document)
    assert await _list_all(persistence) == sorted(ids, reverse=True)


@pytest.mark.parametrize(
    "stack", ["redis", pytest.param("redis-live", marks=pytest.mark.redis)], indirect=True
)
async def test_redis_lists_workflows_of_earlier_versions(stack):
    """They have no creation time and can sit in the set of an old status."""
    persistence, _results, _coord = stack
    await persistence.connect()
    old = ["wf-b", "wf-c", "wf-a"]
    await _save_workflows(persistence, old)
    await persistence.client.delete(persistence.key("wf", "created"))
    document = await persistence.get_workflow_state("wf-b")
    await persistence.save_workflow_state("wf-b", {**document, "status": "completed"})
    running = persistence.key("wf", "status", "running")
    await persistence.client.sadd(running, "wf-b", "wf-missing")
    await _save_workflows(persistence, ["new"])

    assert await _list_all(persistence) == ["new", "wf-c", "wf-b", "wf-a"]
    assert await _list_all(persistence, "running", limit=1) == ["new", "wf-c", "wf-a"]
    # Listing repaired the set, so it is not read again next time.
    assert await persistence.client.smembers(running) == {"new", "wf-c", "wf-a"}


async def test_redis_status_repair_does_not_undo_a_concurrent_change(monkeypatch):
    from taskflow.backends.redis import RedisPersistence

    persistence = RedisPersistence(client=fake_redis_client())
    await _save_workflows(persistence, ["wf"])
    document = await persistence.get_workflow_state("wf")
    await persistence.save_workflow_state("wf", {**document, "status": "failed"})
    running = persistence.key("wf", "status", "running")
    await persistence.client.sadd(running, "wf")
    evaluate = persistence._eval

    async def retried_meanwhile(*args):
        monkeypatch.undo()
        await persistence.save_workflow_state("wf", {**document, "status": "running"})
        return await evaluate(*args)

    monkeypatch.setattr(persistence, "_eval", retried_meanwhile)
    await persistence.list_workflows(status="running")
    assert (await persistence.list_workflows(status="running")).total == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_iter_workflows_survives_status_changes(stack):
    """Nothing is skipped or repeated while the listed workflows change status."""
    persistence, _results, _coord = stack
    await persistence.connect()

    async def save(workflow_id: str, status: str) -> None:
        document = {"id": workflow_id, "definition": {"steps": []}, "state": {}, "status": status}
        await persistence.save_workflow_state(workflow_id, document)

    active = {f"wf{n:02}": ("suspended", "running")[n % 2] for n in range(11)}
    for workflow_id, status in active.items():
        await save(workflow_id, status)
    await save("done", "completed")

    seen: list[str] = []
    async for batch in persistence.iter_workflows(("suspended", "running"), batch_size=3):
        assert 0 < len(batch) <= 3
        for document in batch:
            assert document == await persistence.get_workflow_state(document["id"])
        seen += [document["id"] for document in batch]
        for workflow_id, status in active.items():
            if workflow_id in seen:
                await save(workflow_id, "completed")  # the list shrinks
            else:  # the rest moves to the other status and back
                active[workflow_id] = "running" if status == "suspended" else "suspended"
                await save(workflow_id, active[workflow_id])
    assert sorted(seen) == sorted(active)

    batches = [b async for b in persistence.iter_workflows(("completed",), batch_size=100)]
    assert [len(batch) for batch in batches] == [12]
    assert [b async for b in persistence.iter_workflows(("failed",))] == []


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_workflow_documents_keep_value_types(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    value = {
        "at": datetime(2027, 1, 1, tzinfo=UTC),
        "pair": (1, [2.0, b"x"]),
        "whole": (1.0, 1e16),
        "infinite": float("-inf"),
    }
    document = {
        "id": "wf1", "definition": {"steps": [], "inputs": [value]}, "state": {}, "status": "running",
    }
    assert await persistence.save_workflow_state("wf1", document)
    for revision in (1, 2):  # loaded and saved again
        loaded = await persistence.get_workflow_state("wf1")
        [stored] = loaded["definition"]["inputs"]
        assert repr(sorted(stored.items())) == repr(sorted(value.items()))
        assert loaded == {**document, "revision": revision}
        assert (await persistence.list_workflows()).items == [loaded]
        if iterate := getattr(persistence, "iter_workflows", None):
            assert [batch async for batch in iterate(("running",))] == [[loaded]]
        assert await persistence.save_workflow_state("wf1", loaded, expected_revision=revision)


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


@pytest.mark.parametrize("expires", [True, False], ids=["expiring", "permanent"])
@pytest.mark.parametrize("result_type", ["return", "exception", "cancelled", "timeout"])
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_result_record_round_trips_every_field(stack, result_type, expires):
    _persistence, results, _coord = stack
    await results.connect()
    now = datetime.now(tz=UTC)
    expected = ResultRecord(
        invocation_id="r1",
        payload=b'\x00\xff"binary"',
        format="custom-format",
        result_type=result_type,
        created_at=now - timedelta(seconds=5),
        expires_at=now + timedelta(seconds=60) if expires else None,
    )
    await results.save_result(dataclasses.replace(expected))
    loaded = await results.get_result("r1")
    assert loaded is not None
    for field in dataclasses.fields(ResultRecord):
        want, got = getattr(expected, field.name), getattr(loaded, field.name)
        if isinstance(want, datetime):
            # Backends store epoch floats; allow for their rounding.
            assert abs(got - want) < timedelta(milliseconds=1), field.name
        else:
            assert got == want, field.name


@pytest.mark.parametrize(
    "stack", ["redis", pytest.param("redis-live", marks=pytest.mark.redis)], indirect=True
)
async def test_redis_reads_results_of_older_versions(stack):
    _persistence, results, _coord = stack
    await results.connect()
    # Exactly what earlier versions wrote: JSON-encoded values, no expires_at.
    await results.client.hset(results.key("res", "old"), mapping={
        "payload": '"NDI="', "format": '"json"', "result_type": '"return"',
        "created_at": "1766634300.25",
    })
    loaded = await results.get_result("old")
    assert loaded == ResultRecord(
        invocation_id="old", payload=b"42", format="json", result_type="return",
        created_at=datetime.fromtimestamp(1766634300.25, tz=UTC), expires_at=None,
    )


@pytest.mark.parametrize(
    "stack", ["redis", pytest.param("redis-live", marks=pytest.mark.redis)], indirect=True
)
async def test_redis_result_ttl_follows_the_latest_record(stack):
    _persistence, results, _coord = stack
    await results.connect()
    record = ResultRecord(
        invocation_id="r", payload=b"1", format="json", result_type="return",
        expires_at=datetime.now(tz=UTC) + timedelta(seconds=60),
    )
    await results.save_result(record)
    assert 0 < await results.client.ttl(results.key("res", "r")) <= 61
    await results.save_result(dataclasses.replace(record, expires_at=None))
    assert await results.client.ttl(results.key("res", "r")) == -1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_coordination_locks_with_fencing(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    token_a = await coordination.acquire_lock("leader", owner="a", ttl=3600.0, now=now)
    assert token_a is not None and token_a.fence == 1
    token_b = await coordination.acquire_lock("leader", owner="b", ttl=3600.0, now=now)
    assert token_b is None  # held
    # renew keeps ownership
    renewed = await coordination.renew_lock("leader", owner="a", fence=1, ttl=3600.0, now=now)
    assert renewed is not None
    # wrong owner cannot release
    assert await coordination.release_lock("leader", owner="b", fence=1) is False
    assert await coordination.release_lock("leader", owner="a", fence=1) is True
    # next acquisition increments the fence (monotonic fencing tokens)
    token_c = await coordination.acquire_lock("leader", owner="b", ttl=3600.0, now=now)
    assert token_c is not None and token_c.fence == 2


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_coordination_lock_expiry_steal(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    await coordination.acquire_lock("exp", owner="a", ttl=0.2, now=now)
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


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_concurrent_callers_fill_a_lease_set_to_its_limit(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()

    async def try_add(member: str) -> bool:
        now = await coordination.now()
        return await coordination.lease_set_try_add("s", member, limit=3, ttl=3600, now=now)

    # Nobody stands aside: exactly the free places are taken, at the first try.
    added = await asyncio.gather(*(try_add(f"e{i}") for i in range(12)))
    assert sum(added) == 3
    holder = f"e{added.index(True)}"
    assert not await try_add(holder)
    assert await coordination.lease_set_count("s", now=await coordination.now()) == 3
    await coordination.lease_set_remove("s", holder)
    assert not await try_add(f"e{added.index(True, added.index(True) + 1)}")  # already in
    assert await try_add("next")
    assert not await try_add("too-many")
    # Ends the lease at once; a short one could be over before the call above.
    await coordination.lease_set_renew([("s", "next")], ttl=-1, now=await coordination.now())
    assert await try_add("after-expiry")


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_lease_set_renewal_extends_only_present_members(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    for key, member in (("a", "e1"), ("a", "e2"), ("b", "e1")):
        now = await coordination.now()
        assert await coordination.lease_set_add(key, member, ttl=3600, now=now)
    await coordination.lease_set_renew(
        [("a", "e1"), ("b", "e1"), ("b", "released"), ("c", "unknown")],
        ttl=-1,  # ends the renewed ones at once, which shows without waiting
        now=await coordination.now(),
    )
    now = await coordination.now()
    assert await coordination.lease_set_has("a", "e2", now=now)
    assert await coordination.lease_set_count("a", now=now) == 1
    assert await coordination.lease_set_count("b", now=now) == 0
    assert await coordination.lease_set_count("c", now=now) == 0

    # Longer than the first lease, and nothing that is not there is added.
    now = await coordination.now()
    assert await coordination.lease_set_add("d", "e1", ttl=1, now=now)
    await coordination.lease_set_renew(
        [("d", "e1"), ("d", "released")], ttl=3600, now=await coordination.now()
    )
    await asyncio.sleep(1.1)
    now = await coordination.now()
    assert await coordination.lease_set_has("d", "e1", now=now)
    assert await coordination.lease_set_count("d", now=now) == 1

    # A shorter lease in the same set does not shorten the others.
    assert await coordination.lease_set_add("d", "short", ttl=0.05, now=now)
    await asyncio.sleep(2.1)  # Redis keeps a key for a second more
    now = await coordination.now()
    assert await coordination.lease_set_count("d", now=now) == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_sliding_window_counts_are_isolated_per_key(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    for expected in (1, 2, 3):
        assert await coordination.record_and_count(
            "slow", window=60, now=await coordination.now()
        ) == expected
    await asyncio.sleep(0.1)
    # A short window on another key must only prune that key's events.
    assert await coordination.record_and_count(
        "fast", window=0.05, now=await coordination.now()
    ) == 1
    assert await coordination.record_and_count(
        "slow", window=60, now=await coordination.now()
    ) == 4
    await asyncio.sleep(0.1)
    assert await coordination.record_and_count(
        "fast", window=0.05, now=await coordination.now()
    ) == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_sliding_window_does_not_record_refused_events(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()

    async def record(limit: int) -> int:
        now = await coordination.now()
        return await coordination.record_and_count("s", window=3600, now=now, limit_hint=limit)

    # Exactly the limit gets in, also when the calls are concurrent.
    counts = await asyncio.gather(*(record(3) for _ in range(10)))
    assert sorted(counts) == [1, 2, 3] + [4] * 7
    assert await record(3) == 4
    assert await record(5) == 4  # three events are in the window, plus this one
    assert await record(0) == 5  # no limit: always recorded
    assert await record(0) == 6


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_cleanup_keeps_events_inside_windows_over_an_hour(stack):
    persistence, _results, coordination = stack
    await persistence.connect()
    await coordination.connect()
    now = await coordination.now()
    await coordination.record_and_count("daily", window=86_400, now=now)
    for backend in (persistence, coordination):
        await backend.cleanup(now=now + timedelta(hours=2))
    assert await coordination.record_and_count(
        "daily", window=86_400, now=await coordination.now()
    ) == 2


async def _rate_event_names(coordination) -> list[str]:
    if hasattr(coordination, "_db"):
        rows = coordination._db.query("SELECT name FROM rate_events ORDER BY name")
    else:
        rows = await coordination._fetchall("SELECT name FROM tf_rate_events ORDER BY name")
    return [row["name"] for row in rows]


SQL_BACKENDS = ["sqlite", pytest.param("postgres", marks=pytest.mark.postgres)]


@pytest.mark.parametrize("stack", SQL_BACKENDS, indirect=True)
async def test_cleanup_removes_rate_events_once_their_window_passed(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = await coordination.now()
    await coordination.record_and_count("minute", window=60, now=now)
    await coordination.record_and_count("daily", window=86_400, now=now)
    await coordination.cleanup(now=now + timedelta(minutes=2))
    assert await _rate_event_names(coordination) == ["daily"]
    await coordination.cleanup(now=now + timedelta(days=2))
    assert await _rate_event_names(coordination) == []


@pytest.mark.parametrize("stack", SQL_BACKENDS, indirect=True)
async def test_rate_events_table_from_older_schema_is_upgraded(stack, tmp_path):
    _persistence, _results, coordination = stack
    await coordination.connect()
    now = (await coordination.now()).timestamp()
    if hasattr(coordination, "_db"):
        from taskflow.backends.sqlite import SQLiteCoordination

        db = coordination._db
        db.execute("DROP TABLE rate_events")
        db.execute("CREATE TABLE rate_events (name TEXT NOT NULL, ts REAL NOT NULL)")
        db.execute("INSERT INTO rate_events (name, ts) VALUES ('old', ?), ('stale', ?)", (now, now - 7200))
        db.execute("PRAGMA user_version = 2")
        await coordination.close()
        coordination = SQLiteCoordination(tmp_path / "contract.sqlite3")
    else:
        await coordination._execute("ALTER TABLE tf_rate_events DROP COLUMN IF EXISTS expires")
        await coordination._execute(
            "INSERT INTO tf_rate_events (name, ts) VALUES ('old', %s), ('stale', %s)", (now, now - 7200)
        )
        await coordination.connect()
    await coordination.cleanup(now=await coordination.now())
    assert await _rate_event_names(coordination) == ["old"]
    assert await coordination.record_and_count("old", window=60, now=await coordination.now()) == 2
    await coordination.close()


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


JSON_VALUES = [
    {"a": [1, {"b": None}]}, {}, [1, "a", None], [], "text", "", "null", '"quoted"', "nul\x00 \ud800",
    None, 0, 1, True, False, 1.5, -0.0, 1e16, 10**30, [float("nan"), float("inf"), float("-inf")],
]


@pytest.mark.parametrize("value", JSON_VALUES, ids=repr)
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_json_values_round_trip(stack, value):
    persistence, _results, _coord = stack
    await persistence.connect()
    manager = CheckpointManager(invocation_id="i", task_name="t", store=persistence)
    await manager.save(value)
    # repr tells 1 from True and 1.0, and shows NaN.
    assert repr((await manager.load()).payload) == repr(value)

    text = json.dumps(value)
    await persistence.append_event(
        EventRecord(
            id="e", event_type="t", payload_json=text, attributes_json=text,
            occurred_at=datetime.now(tz=UTC),
        )
    )
    listed = (await persistence.list_events()).items[0]
    for event in (await persistence.get_event("e"), listed):
        assert repr(json.loads(event.payload_json)) == repr(value)
        assert repr(json.loads(event.attributes_json)) == repr(value)


@pytest.mark.postgres
@pytest.mark.parametrize("stack", ["postgres"], indirect=True)
async def test_postgres_instances_starting_together_do_not_deadlock(stack):
    persistence, _results, _coord = stack
    for _ in range(5):
        await asyncio.gather(*(persistence.connect() for _ in range(8)))


@pytest.mark.postgres
@pytest.mark.parametrize("stack", ["postgres"], indirect=True)
async def test_postgres_start_does_not_wait_for_running_transactions(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    pool = await persistence._connect_pool()
    async with pool.connection() as busy, busy.transaction():
        await busy.execute("LOCK TABLE tf_invocations, tf_schedules IN ROW EXCLUSIVE MODE")
        # Also a backup, which reads every table, must not hold up a start.
        await busy.execute("LOCK TABLE tf_events, tf_outbox IN ACCESS SHARE MODE")
        await asyncio.wait_for(persistence.connect(), timeout=20)


@pytest.mark.postgres
@pytest.mark.parametrize("stack", ["postgres"], indirect=True)
async def test_postgres_upgrade_does_not_deadlock_with_running_transactions(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    # As an earlier version left it: something is missing on two tables.
    await persistence._execute("DROP INDEX tf_inv_task_idx")
    await persistence._execute("ALTER TABLE tf_schedules DROP COLUMN tenant")

    pool = await persistence._connect_pool()
    async with pool.connection() as busy:
        async with busy.transaction():
            await busy.execute("LOCK TABLE tf_schedules IN ROW EXCLUSIVE MODE")
            upgrade = asyncio.create_task(persistence.connect())
            waiting = "SELECT 1 AS n FROM pg_locks WHERE NOT granted AND relation = 'tf_schedules'::regclass"
            while not upgrade.done() and await persistence._fetchone(waiting) is None:
                await asyncio.sleep(0.01)
            # The upgrade waits for us; it must not hold what we need next.
            await busy.execute("LOCK TABLE tf_invocations IN ROW EXCLUSIVE MODE")
        await upgrade
    assert await persistence._fetchone(
        "SELECT to_regclass('tf_inv_task_idx') AS found, count(tenant) AS n FROM tf_schedules"
    ) == {"found": "tf_inv_task_idx", "n": 0}


@pytest.mark.postgres
@pytest.mark.parametrize("stack", ["postgres"], indirect=True)
async def test_postgres_finds_the_runs_of_a_schedule_by_index(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    # Before schema v2 the indexed column was missing too.
    await persistence._execute("ALTER TABLE tf_invocations DROP COLUMN schedule_id")
    await persistence.connect()
    await persistence._execute(
        """INSERT INTO tf_invocations (id, task_name, queue, status, created_at, schedule_id)
           SELECT 'inv-' || i, 't', 'q', 'succeeded', i, 'sch-' || mod(i, 500)
           FROM generate_series(1, 5000) i"""
    )
    await persistence._execute("ANALYZE tf_invocations")

    asked = []
    fetchall = persistence._fetchall

    async def explained(sql, params=()):
        asked.append(await fetchall(f"EXPLAIN {sql}", params))
        return await fetchall(sql, params)

    persistence._fetchall = explained
    page = await persistence.list_invocations(InvocationFilter(schedule_id="sch-3"), limit=50)

    assert page.total == 10
    [plan] = asked
    text = "\n".join(row["QUERY PLAN"] for row in plan)
    assert "tf_inv_schedule_idx" in text and "Seq Scan" not in text, text


@pytest.mark.postgres
@pytest.mark.parametrize("stack", ["postgres"], indirect=True)
async def test_postgres_upgrade_gives_up_on_a_table_in_use(stack, monkeypatch):
    persistence, _results, _coord = stack
    await persistence.connect()
    await persistence._execute("ALTER TABLE tf_schedules DROP COLUMN tenant")
    pool = await persistence._connect_pool()
    monkeypatch.setattr("taskflow.backends.postgres._TABLE_WAIT_SECONDS", 0.05)
    async with pool.connection() as busy, busy.transaction():
        await busy.execute("LOCK TABLE tf_schedules IN ACCESS SHARE MODE")
        with pytest.raises(BackendUnavailableError, match="another transaction uses the table") as info:
            await persistence.connect()
    assert "tf_schedules ADD COLUMN" in info.value.context["statement"]
    await persistence.connect()  # goes on where it stopped
    await persistence._fetchone("SELECT count(tenant) FROM tf_schedules")


@pytest.mark.postgres
@pytest.mark.parametrize("stack", ["postgres"], indirect=True)
async def test_postgres_reads_json_stored_as_jsonb_by_earlier_versions(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    for table, column in (
        ("tf_checkpoints", "payload_json"),
        ("tf_events", "payload_json"),
        ("tf_events", "attributes_json"),
    ):
        await persistence._execute(
            f"""ALTER TABLE {table} ALTER COLUMN {column} DROP DEFAULT,
                ALTER COLUMN {column} TYPE JSONB USING {column}::jsonb,
                ALTER COLUMN {column} SET DEFAULT '{{}}'::jsonb"""
        )
    values = [{"a": 1}, [1, "a"], "text", "{}", None, 0, False]

    async def store_like_earlier_versions(prefix: str) -> None:
        for index, value in enumerate(values):
            await persistence._execute(
                """INSERT INTO tf_checkpoints (invocation_id, task_name, payload_json)
                   VALUES (%s, 't', %s::jsonb)""",
                (f"{prefix}{index}", json.dumps(value)),
            )
            await persistence._execute(
                """INSERT INTO tf_events (id, event_type, payload_json, attributes_json)
                   VALUES (%s, 't', %s::jsonb, %s::jsonb)""",
                (f"{prefix}{index}", json.dumps(value), json.dumps(value)),
            )

    await store_like_earlier_versions("before")
    # Several instances may start at once.
    await asyncio.gather(*(persistence.connect() for _ in range(4)))
    # An instance of an earlier version may still be running next to them.
    await store_like_earlier_versions("after")
    for prefix in ("before", "after"):
        for index, value in enumerate(values):
            checkpoint = await persistence.get_checkpoint(f"{prefix}{index}")
            event = await persistence.get_event(f"{prefix}{index}")
            for text in (checkpoint.payload_json, event.payload_json, event.attributes_json):
                assert repr(json.loads(text)) == repr(value)


def _claim(name: str, *, expires_in: float, attempt: int = 1) -> ExecutionRecord:
    now = datetime.now(tz=UTC)
    return ExecutionRecord(
        id=f"exe-{name}",
        invocation_id="inv-claim",
        attempt=attempt,
        worker_id=f"worker-{name}",
        started_at=now,
        fence=1,
        lease_expires_at=now + timedelta(seconds=expires_in),
    )


async def _invocation_to_claim(persistence, status: TaskState = TaskState.QUEUED) -> None:
    await persistence.connect()
    await persistence.save_invocation(
        TaskInvocation(
            id="inv-claim",
            task_name="t",
            queue="q",
            status=status,
            created_at=datetime.now(tz=UTC),
        )
    )


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_claim_is_refused_until_the_owners_lease_expired(stack):
    persistence, _, _ = stack
    await _invocation_to_claim(persistence)
    updated = await persistence.claim_invocation(_claim("a", expires_in=3600, attempt=2))
    assert (updated.status, updated.worker_id, updated.attempts) == (
        TaskState.CLAIMED,
        "worker-a",
        2,
    )
    assert await persistence.claim_invocation(_claim("b", expires_in=3600)) is None
    assert (await persistence.get_invocation("inv-claim")).worker_id == "worker-a"
    history = await persistence.get_execution_history("inv-claim")
    [execution] = history.items
    assert (execution.id, execution.status) == ("exe-a", ExecutionStatus.RUNNING)

    assert await persistence.renew_execution_lease("exe-a", fence=1, lease_seconds=-5)
    updated = await persistence.claim_invocation(_claim("b", expires_in=3600))
    assert updated.worker_id == "worker-b"
    history = await persistence.get_execution_history("inv-claim")
    assert {item.id: item.status for item in history.items} == {
        "exe-a": ExecutionStatus.LOST,
        "exe-b": ExecutionStatus.RUNNING,
    }


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_only_waiting_invocations_can_be_claimed(stack):
    persistence, _, _ = stack
    # Left by a worker of an older version that died between its two steps.
    await _invocation_to_claim(persistence, TaskState.CLAIMED)
    assert await persistence.claim_invocation(_claim("a", expires_in=-5)) is not None
    for status in (TaskState.RUNNING, TaskState.SUCCEEDED, TaskState.RETRYING):
        await _invocation_to_claim(persistence, status)
        assert await persistence.claim_invocation(_claim("b", expires_in=60)) is None
        assert (await persistence.get_invocation("inv-claim")).status is status
    missing = dataclasses.replace(_claim("c", expires_in=60), invocation_id="missing")
    assert await persistence.claim_invocation(missing) is None


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_concurrent_claims_have_one_winner(stack):
    persistence, _, _ = stack
    await _invocation_to_claim(persistence)
    claims = [_claim(str(n), expires_in=3600) for n in range(8)]
    results = await asyncio.gather(*(persistence.claim_invocation(claim) for claim in claims))
    [winner] = [result for result in results if result is not None]
    [execution] = (await persistence.get_execution_history("inv-claim")).items
    assert execution.worker_id == winner.worker_id


# -- effects of a transition ----------------------------------------------------------
@pytest.mark.parametrize("owned", [False, True], ids=["any", "owned"])
@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_transition_writes_its_effects_atomically(stack, owned):
    """Headers, outbox message and dead letter follow the status, or none does."""
    persistence, _results, _coord = stack
    await persistence.connect()
    assert persistence.capabilities().transition_effects
    now = datetime.now(tz=UTC)
    await persistence.save_invocation(
        TaskInvocation(
            id="inv-effects",
            task_name="demo",
            queue="q",
            args=((1, 2),),
            status=TaskState.QUEUED,
            created_at=now,
            headers={"old": "1"},
        )
    )
    claim = ExecutionRecord(
        id="exe-effects",
        invocation_id="inv-effects",
        attempt=1,
        worker_id="w",
        started_at=now,
        fence=3,
        lease_expires_at=now + timedelta(seconds=60),
    )
    assert await persistence.claim_invocation(claim)

    async def move(expected: TaskState, *, fence: int = 3, name: str):
        owner = {"owner": ExecutionClaim("exe-effects", fence)} if owned else {}
        return await persistence.transition_invocation(
            "inv-effects",
            to_status=TaskState.FAILED,
            expected_from=frozenset({expected, TaskState.PENDING}),
            headers={"new": '\u00e9/"x"'},
            scheduled_at=now + timedelta(hours=1),
            dispatch=TaskMessage(
                id=f"msg-{name}",
                invocation_id="inv-effects",
                task_name="demo",
                queue="q",
                payload=b"\x00\xff",
                created_at=now,
            ),
            dead_letter=DeadLetterRecord(
                id=f"dlq-{name}",
                invocation_id="inv-effects",
                task_name="demo",
                queue="q",
                error="ValueError: \u00e9",
                exc_type="ValueError",
                attempts=2,
                created_at=now,
                classification="poison",
                args_json='[[1, 2], {"a": {}}, []]',
                kwargs_json="{}",
            ),
            **owner,
        )

    assert await move(TaskState.RETRYING, name="wrong-status") is None
    if owned:
        assert await move(TaskState.CLAIMED, fence=2, name="wrong-fence") is None
    unchanged = await persistence.get_invocation("inv-effects")
    assert (unchanged.status, unchanged.headers) == (TaskState.CLAIMED, {"old": "1"})
    assert unchanged.scheduled_at is None
    assert await persistence.count_unsent_outbox() == 0
    assert (await persistence.list_dead_letters(archived=None)).total == 0

    updated = await move(TaskState.CLAIMED, name="done")
    stored = await persistence.get_invocation("inv-effects")
    assert stored.copy_with(updated_at=now) == updated.copy_with(updated_at=now)
    assert (updated.status, updated.headers) == (TaskState.FAILED, {"new": '\u00e9/"x"'})
    assert updated.args == ((1, 2),)
    assert abs(updated.scheduled_at - now - timedelta(hours=1)) < timedelta(milliseconds=1)
    assert (await persistence.count_by_status([TaskState.FAILED])) == {"failed": 1}
    [letter] = (await persistence.list_dead_letters()).items
    assert letter == await persistence.get_dead_letter("dlq-done")
    assert (letter.error, letter.classification, letter.attempts) == (
        "ValueError: \u00e9",
        "poison",
        2,
    )
    assert json.loads(letter.args_json) == [[1, 2], {"a": {}}, []]
    [record] = await persistence.consume_outbox(limit=10)
    message = _message_from_json(record.message_json)
    assert (message.id, message.payload) == ("msg-done", b"\x00\xff")
    # Repeating it, as after a crash, is refused and adds nothing.
    assert await move(TaskState.CLAIMED, name="again") is None
    assert (await persistence.list_dead_letters(archived=None)).total == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_a_lock_used_for_the_first_time_has_one_owner(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    for round_ in range(5):
        now = await coordination.now()
        tokens = await asyncio.gather(
            *(
                coordination.acquire_lock(f"new-{round_}", owner=f"o{i}", ttl=60, now=now)
                for i in range(4)
            )
        )
        assert sum(token is not None for token in tokens) == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_schedulers_starting_together_elect_one_leader(stack):
    from taskflow.scheduler.coordinator import ScheduleCoordinator

    persistence, _results, coordination = stack
    await coordination.connect()
    for round_ in range(5):
        now = await coordination.now()
        schedulers = [
            ScheduleCoordinator(
                persistence,
                scheduler_id=f"s{i}",
                coordination=coordination,
                leader_lock_key=f"leader-{round_}",
            )
            for i in range(4)
        ]
        leading = await asyncio.gather(*(s.renew_leadership(now) for s in schedulers))
        assert sum(leading) == 1


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_a_token_bucket_used_for_the_first_time_keeps_its_capacity(stack):
    _persistence, _results, coordination = stack
    await coordination.connect()
    for round_ in range(5):
        now = await coordination.now()
        taken = await asyncio.gather(
            *(
                coordination.token_bucket_take(
                    f"new-{round_}", capacity=1, refill_rate=0.001, now=now
                )
                for _ in range(4)
            )
        )
        assert sum(allowed for allowed, _wait in taken) == 1


# -- retention ---------------------------------------------------------------- #
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)
CUTOFF = datetime(2021, 1, 1, tzinfo=UTC)


async def _finished(persistence, invocation_id, status=TaskState.SUCCEEDED, **changes):
    old = {"created_at": LONG_AGO, "finished_at": LONG_AGO, "updated_at": LONG_AGO, **changes}
    record = dataclasses.replace(make_invocation(invocation_id, status), **old)
    await persistence.save_invocation(record)
    return record


async def _delete_finished(persistence, before=CUTOFF, limit=500):
    deleted, cursor = await persistence.delete_finished_invocations(before=before, limit=limit)
    while cursor is not None:
        more, cursor = await persistence.delete_finished_invocations(
            before=before, limit=limit, cursor=cursor
        )
        deleted += more
    return sorted(deleted)


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_retention_deletes_only_old_finished_invocations(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    assert persistence.capabilities().retention
    finished = [
        TaskState.SUCCEEDED,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.TIMED_OUT,
    ]
    for state in TaskState:
        await _finished(persistence, f"old-{state.value}", state)
        await _finished(
            persistence, f"new-{state.value}", state, finished_at=datetime.now(UTC)
        )
    await persistence.start_execution(
        ExecutionRecord(id="exe-1", invocation_id="old-failed", attempt=1, worker_id="w", fence=1)
    )
    await CheckpointManager(
        invocation_id="old-failed", task_name="demo.task", store=persistence
    ).save({"at": 1})

    # Small batches, so that the cursor has to survive deletions.
    assert await _delete_finished(persistence, limit=3) == sorted(
        f"old-{state.value}" for state in finished
    )

    assert await persistence.get_invocation("old-failed") is None
    assert (await persistence.get_execution_history("old-failed")).total == 0
    assert await persistence.get_checkpoint("old-failed") is None
    listed = await persistence.list_invocations(InvocationFilter(), limit=100)
    assert listed.total == 2 * len(TaskState) - len(finished)
    counts = await persistence.count_by_status(list(TaskState))
    assert {s: counts[s.value] for s in TaskState} == {
        s: 1 if s in finished else 2 for s in TaskState
    }


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_retention_keeps_what_is_still_needed(stack):
    persistence, _results, _coord = stack
    await persistence.connect()
    for status in ("running", "suspended", "compensating", "completed", "failed"):
        await persistence.save_workflow_state(
            f"wf-{status}", {"id": f"wf-{status}", "name": "w", "status": status}
        )
        await _finished(persistence, f"step-{status}", workflow_id=f"wf-{status}")
    for name in ("open", "archived", "resolved"):
        await _finished(persistence, f"dead-{name}", TaskState.FAILED)
        await persistence.save_dead_letter(
            DeadLetterRecord(
                id=f"dlq-{name}",
                invocation_id=f"dead-{name}",
                task_name="demo.task",
                queue="default",
                error="boom",
                exc_type="ValueError",
                attempts=1,
                created_at=LONG_AGO,
            )
        )
    await persistence.archive_dead_letter("dlq-archived", now=LONG_AGO)
    await persistence.resolve_dead_letter("dlq-resolved", now=LONG_AGO)
    for status in (ScheduleStatus.ACTIVE, ScheduleStatus.PAUSED, ScheduleStatus.COMPLETED):
        invocation = await _finished(persistence, f"once-{status.value}", TaskState.CANCELLED)
        await persistence.save_schedule(
            ScheduleRecord(
                id=f"sch-{status.value}",
                task_name="demo.task",
                trigger={"type": "once", "run_at": LONG_AGO.isoformat()},
                status=status,
                options={"invocation_id": invocation.id},
            )
        )
    keyed = dataclasses.replace(
        make_invocation("keyed", TaskState.SUCCEEDED),
        created_at=LONG_AGO,
        finished_at=LONG_AGO,
        updated_at=LONG_AGO,
        idempotency_key="order-1",
    )
    await persistence.insert_idempotent_invocation(
        keyed, key="order-1", expires_at=datetime.now(UTC) + timedelta(days=1)
    )

    assert await _delete_finished(persistence) == [
        "dead-resolved",
        "once-completed",
        "step-completed",
        "step-failed",
    ]


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_retention_counts_from_the_last_change(stack):
    """A cancel sets no finish time, and a retried task keeps the old one."""
    persistence, _results, _coord = stack
    await persistence.connect()
    await _finished(persistence, "retried", TaskState.FAILED)
    for state, expected in (
        (TaskState.QUEUED, TaskState.FAILED),
        (TaskState.CANCELLED, TaskState.QUEUED),
    ):
        assert await persistence.transition_invocation(
            "retried", to_status=state, expected_from=frozenset({expected})
        )
    assert await _delete_finished(persistence) == []
    assert await _delete_finished(persistence, datetime.now(UTC) + timedelta(days=1)) == ["retried"]


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_retention_spares_a_task_retried_after_it_was_selected(stack, monkeypatch):
    persistence, _results, _coord = stack
    await persistence.connect()
    await _finished(persistence, "retried", TaskState.FAILED)
    await _finished(persistence, "other", TaskState.FAILED)
    selected = asyncio.Event()
    go_on = asyncio.Event()

    async def retry() -> None:
        assert await persistence.transition_invocation(
            "retried",
            to_status=TaskState.QUEUED,
            expected_from=frozenset({TaskState.FAILED}),
        )

    # Stop each backend between its selection and its atomic delete.
    kind = type(persistence).__name__
    if kind == "RedisPersistence":
        evaluate = persistence._eval

        async def paused_eval(script, *args):
            if "deleted" in script:
                selected.set()
                await go_on.wait()
            return await evaluate(script, *args)

        monkeypatch.setattr(persistence, "_eval", paused_eval)
    elif kind == "SQLitePersistence":
        import sqlite3

        transaction = persistence._db.transaction
        path = persistence._db.query("PRAGMA database_list")[0]["file"]

        def changed_transaction(fn):
            # The page was selected; another process retries before the delete.
            with sqlite3.connect(path) as other:
                other.execute("UPDATE invocations SET status='queued' WHERE id='retried'")
            other.close()
            selected.set()
            return transaction(fn)

        monkeypatch.setattr(persistence._db, "transaction", changed_transaction)
    elif kind == "PostgresPersistence":
        pool = await persistence._connect_pool()
        async with pool.connection() as conn, conn.transaction():
            await conn.execute("UPDATE tf_invocations SET status='queued' WHERE id='retried'")
            # The retry is not committed: the row is skipped, not waited for.
            deleted = await asyncio.wait_for(_delete_finished(persistence), 20)
        assert deleted == ["other"]
        assert (await persistence.get_invocation("retried")).status is TaskState.QUEUED
        return
    else:  # memory selects and deletes under one lock: retry while it waits for it
        async with persistence._lock:
            retrying = asyncio.create_task(retry())
            await asyncio.sleep(0)
            deleting = asyncio.create_task(_delete_finished(persistence))
            await asyncio.sleep(0)
        await retrying
        assert await deleting == ["other"]
        return

    deleting = asyncio.create_task(_delete_finished(persistence))
    await asyncio.wait_for(selected.wait(), 20)
    if kind == "RedisPersistence":
        monkeypatch.setattr(persistence, "_eval", evaluate)
        await retry()
        go_on.set()
    assert await deleting == ["other"]
    assert (await persistence.get_invocation("retried")).status is TaskState.QUEUED


@pytest.mark.parametrize("stack", STACK_BACKENDS, indirect=True)
async def test_retention_with_several_schedulers_deletes_each_task_once(stack):
    persistence, results, _coord = stack
    await persistence.connect()
    await results.connect()
    for number in range(40):
        await _finished(persistence, f"inv-{number}")
        await results.save_result(
            ResultRecord(f"inv-{number}", payload=b"1", format="json", result_type="return")
        )
    engines = [
        SchedulerEngine(
            persistence=persistence,
            queue=None,
            dispatcher=None,
            coordinator=None,
            submit=None,
            results=results,
            retention_days=30,
        )
        for _ in range(3)
    ]
    assert sum(await asyncio.gather(*(engine.delete_finished() for engine in engines))) == 40
    assert [await results.get_result(f"inv-{number}") for number in range(40)] == [None] * 40
