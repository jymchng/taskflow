"""Contract tests: persistence protocol v2 additions (audit, checkpoints,
events, outbox leases, schedule revisions, dead-letter management).

These run against **every** durable backend so third-party implementations can
reuse them (PRD 18.3 / 23.6).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)


def _deadline(seconds: float = 5.0) -> datetime:
    return datetime.now(tz=UTC) + timedelta(seconds=seconds)


# Params: (persistence_factory, backend_name)
BACKENDS: list[tuple[str, Any]] = []


def _memory_persistence():
    from taskflow.backends.memory import MemoryPersistence

    return MemoryPersistence()


def _sqlite_persistence(tmp_path):
    from taskflow.backends.sqlite import SQLitePersistence

    return SQLitePersistence(tmp_path / "contract.sqlite3")


PERSISTENCE_BACKENDS = [
    "memory",
    "sqlite",
    "redis",
    pytest.param("redis-live", marks=pytest.mark.redis),
    pytest.param("postgres", marks=pytest.mark.postgres),
]


@pytest.fixture(params=PERSISTENCE_BACKENDS)
async def persistence(request, tmp_path):
    param = request.param
    if param == "redis-live":
        from taskflow.backends.redis import RedisPersistence

        async with live_redis_client() as (client, prefix):
            backend = RedisPersistence(client=client, prefix=prefix)
            await backend.connect()
            yield backend
            await backend.close()
        return
    if param == "memory":
        backend = _memory_persistence()
    elif param == "sqlite":
        backend = _sqlite_persistence(tmp_path)
    elif param == "redis":
        from taskflow.backends.redis import RedisPersistence

        backend = RedisPersistence(client=fake_redis_client())
        await backend.connect()
    elif param == "postgres":
        from taskflow.backends.postgres import PostgresPersistence

        dsn = require_postgres()
        await reset_postgres(dsn)
        backend = PostgresPersistence(dsn)
        await backend.connect()
    else:
        raise ValueError(f"unknown persistence backend {param}")
    yield backend
    await backend.close()


# -- audit log ---------------------------------------------------------------- #
async def test_audit_append_and_filter(persistence) -> None:
    from taskflow.persistence.models import AuditRecord

    for index in range(3):
        await persistence.append_audit(
            AuditRecord(
                id=f"aud-{index}",
                at=datetime.now(tz=UTC),
                actor="alice",
                action="task.retry" if index % 2 == 0 else "task.cancel",
                target_type="invocation",
                target_id=f"inv-{index}",
                details={"reason": "manual"},
            )
        )
    page = await persistence.list_audit(limit=10)
    assert page.total == 3
    retries = await persistence.list_audit(action="task.retry", limit=10)
    assert retries.total == 2
    by_target = await persistence.list_audit(target_id="inv-1", limit=10)
    assert by_target.total == 1


# -- checkpoints -------------------------------------------------------------- #
async def test_checkpoint_upsert(persistence) -> None:
    from taskflow.persistence.models import CheckpointRecord

    record = CheckpointRecord(
        invocation_id="inv-cp",
        task_name="import",
        version=2,
        payload_json='{"position": 10}',
    )
    await persistence.save_checkpoint(record)
    await persistence.save_checkpoint(record)  # atomic upsert
    loaded = await persistence.get_checkpoint("inv-cp")
    assert loaded is not None
    assert loaded.version == 2
    assert loaded.payload_json == '{"position": 10}'
    assert await persistence.delete_checkpoint("inv-cp") is True
    assert await persistence.get_checkpoint("inv-cp") is None


# -- application event log ----------------------------------------------------- #
async def test_event_log_and_dedup(persistence) -> None:
    from taskflow.persistence.models import EventRecord

    record = EventRecord(
        id="evt-1",
        event_type="customer.created",
        payload_json='{"customer_id": 7}',
        attributes_json="{}",
        occurred_at=datetime.now(tz=UTC),
    )
    await persistence.append_event(record)
    page = await persistence.list_events(event_type="customer.created", limit=10)
    assert page.total == 1
    fetched = await persistence.get_event("evt-1")
    assert fetched is not None and fetched.event_type == "customer.created"

    # Exactly-once consumer bookkeeping (EVT-005).
    assert await persistence.mark_event_consumed("email-sender", "evt-1") is True
    assert await persistence.mark_event_consumed("email-sender", "evt-1") is False
    assert await persistence.mark_event_consumed("audit-sink", "evt-1") is True
    consumers = await persistence.list_event_consumers("evt-1")
    assert sorted(consumers) == ["audit-sink", "email-sender"]


async def test_dead_letter_event_listing(persistence) -> None:
    from taskflow.persistence.models import EventRecord

    await persistence.append_event(
        EventRecord(id="evt-ok", event_type="order.paid", occurred_at=datetime.now(tz=UTC))
    )
    dead = EventRecord(
        id="evt-dead",
        event_type="order.paid",
        occurred_at=datetime.now(tz=UTC),
        dead_letter=True,
        delivery_error="handler exhausted retries",
    )
    await persistence.append_event(dead)
    dead_page = await persistence.list_events(dead_letter=True, limit=10)
    assert [r.id for r in dead_page.items] == ["evt-dead"]
    ok_page = await persistence.list_events(dead_letter=False, limit=10)
    assert [r.id for r in ok_page.items] == ["evt-ok"]


# -- outbox leases (REL-002 / REL-004) ------------------------------------------ #
async def test_outbox_lease_claim_and_recovery(persistence) -> None:
    from taskflow.core.invocation import TaskInvocation
    from taskflow.core.messages import TaskMessage
    from taskflow.core.states import TaskState

    invocation = TaskInvocation(
        id="inv-out",
        task_name="demo.task",
        status=TaskState.QUEUED,
        created_at=datetime.now(tz=UTC),
    )
    message = TaskMessage(
        id="msg-out",
        invocation_id="inv-out",
        task_name="demo.task",
        queue="default",
        attempt=0,
    )
    # Production write path: invocation + dispatch intent commit together.
    await persistence.save_invocation(invocation, dispatch=message)

    claimed = await persistence.consume_outbox(limit=10, claimed_by="disp-1", lease_seconds=60)
    assert len(claimed) == 1
    record_id = claimed[0].id
    # Another dispatcher must not see the leased row.
    other = await persistence.consume_outbox(limit=10, claimed_by="disp-2", lease_seconds=60)
    assert other == []
    # Failure releases the claim and increments attempts.
    await persistence.record_outbox_failure([record_id], "broker down")
    retry = await persistence.consume_outbox(limit=10, claimed_by="disp-2", lease_seconds=60)
    assert [r.id for r in retry] == [record_id]
    assert retry[0].attempts == 1
    assert retry[0].last_error == "broker down"
    # Release again, then take a zero-length lease so the claim is expired
    # immediately; recovery must hand the row back (REL-004).
    await persistence.record_outbox_failure([record_id], "still down")
    assert await persistence.consume_outbox(limit=10, claimed_by="disp-1", lease_seconds=0)
    recovered = await persistence.recover_expired_outbox(now=datetime.now(tz=UTC) + timedelta(seconds=1))
    assert [r.id for r in recovered] == [record_id]
    await persistence.mark_outbox_sent([record_id])
    assert await persistence.count_unsent_outbox() == 0


# -- schedule revisions (SCH-005) ------------------------------------------------ #
async def test_schedule_revision_invalidation(persistence) -> None:
    from taskflow.persistence.models import ScheduleRecord

    record = ScheduleRecord(
        id="sch-rev",
        task_name="demo.task",
        trigger={"type": "interval", "every": 60, "fixed_rate": True},
        next_run_at=datetime.now(tz=UTC) - timedelta(seconds=10),
    )
    await persistence.save_schedule(record)
    claimed = await persistence.claim_due_schedules(
        now=datetime.now(tz=UTC), scheduler_id="s-1", lease_seconds=60
    )
    assert [s.id for s in claimed] == ["sch-rev"]
    revision_at_claim = claimed[0].revision

    # Someone updates the schedule while it is claimed -> revision bumps.
    fresh = await persistence.get_schedule("sch-rev")
    assert fresh is not None
    fresh.description = "updated mid-flight"
    await persistence.save_schedule(fresh)
    assert fresh.revision > revision_at_claim

    # The stale release is rejected.
    released = await persistence.release_schedule_claim(
        "sch-rev",
        scheduler_id="s-1",
        next_run_at=datetime.now(tz=UTC) + timedelta(seconds=60),
        run_count=1,
        last_run_at=datetime.now(tz=UTC),
        expected_revision=revision_at_claim,
    )
    assert released is False
    # A release with the correct revision succeeds.
    fresh2 = await persistence.get_schedule("sch-rev")
    assert fresh2 is not None
    expected_final_revision = fresh2.revision + 1
    released2 = await persistence.release_schedule_claim(
        "sch-rev",
        scheduler_id="s-1",
        next_run_at=datetime.now(tz=UTC) + timedelta(seconds=60),
        run_count=1,
        last_run_at=datetime.now(tz=UTC),
        expected_revision=fresh2.revision,
    )
    assert released2 is True
    final = await persistence.get_schedule("sch-rev")
    assert final is not None and final.revision == expected_final_revision


# -- dead letters (PRD 8.4) ------------------------------------------------------- #
async def test_dead_letter_management(persistence) -> None:
    from taskflow.persistence.models import DeadLetterRecord

    now = datetime.now(tz=UTC)
    record = DeadLetterRecord(
        id="dlq-1",
        invocation_id="inv-dlq",
        task_name="demo.task",
        queue="default",
        error="ValueError: bad",
        exc_type="ValueError",
        attempts=5,
        created_at=now,
        classification="poison",
        args_json="[1, 2]",
        kwargs_json='{"attempt": "x"}',
        tenant="acme",
    )
    await persistence.save_dead_letter(record)
    page = await persistence.list_dead_letters(limit=10)
    assert page.total == 1
    fetched = await persistence.get_dead_letter("dlq-1")
    assert fetched is not None
    assert fetched.classification == "poison"
    assert fetched.tenant == "acme"

    assert await persistence.archive_dead_letter("dlq-1", now=now) is True
    active = await persistence.list_dead_letters(limit=10, archived=False)
    assert active.total == 0
    archived = await persistence.list_dead_letters(limit=10, archived=True)
    assert archived.total == 1
    everything = await persistence.list_dead_letters(limit=10, archived=None)
    assert everything.total == 1

    assert await persistence.discard_dead_letter("dlq-1") is True
    assert await persistence.get_dead_letter("dlq-1") is None


# -- invocation schedule linkage --------------------------------------------------- #
async def test_invocation_schedule_id_filter(persistence) -> None:
    from taskflow.core.invocation import TaskInvocation
    from taskflow.core.states import TaskState
    from taskflow.persistence.protocols import InvocationFilter

    now = datetime.now(tz=UTC)
    await persistence.save_invocation(
        TaskInvocation(id="inv-s1", task_name="t", status=TaskState.QUEUED, created_at=now, schedule_id="sch-x")
    )
    await persistence.save_invocation(
        TaskInvocation(id="inv-s2", task_name="t", status=TaskState.QUEUED, created_at=now)
    )
    page = await persistence.list_invocations(InvocationFilter(schedule_id="sch-x"), limit=10)
    assert [inv.id for inv in page.items] == ["inv-s1"]
    by_workflow = await persistence.list_invocations(InvocationFilter(workflow_id="wf-1"), limit=10)
    assert by_workflow.total == 0


async def test_invocation_statuses_filter(persistence) -> None:
    from taskflow.core.invocation import TaskInvocation
    from taskflow.core.states import TaskState
    from taskflow.persistence.protocols import InvocationFilter

    now = datetime.now(tz=UTC)
    states = (TaskState.QUEUED, TaskState.RUNNING, TaskState.SUCCEEDED, TaskState.QUEUED)
    for index, state in enumerate(states):
        await persistence.save_invocation(
            TaskInvocation(
                id=f"inv-{index}",
                task_name="t",
                status=state,
                created_at=now + timedelta(seconds=index),
                schedule_id="other" if index == 3 else "sch",
            )
        )
    active = (TaskState.QUEUED, TaskState.RUNNING)
    page = await persistence.list_invocations(InvocationFilter(statuses=active), limit=2)
    assert ([inv.id for inv in page.items], page.total) == (["inv-3", "inv-1"], 3)
    page = await persistence.list_invocations(InvocationFilter(statuses=active, schedule_id="sch"))
    assert [inv.id for inv in page.items] == ["inv-1", "inv-0"]
    both = InvocationFilter(status=TaskState.RUNNING, statuses=active)
    assert [inv.id for inv in (await persistence.list_invocations(both)).items] == ["inv-1"]
