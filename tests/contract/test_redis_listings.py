"""Redis: lists read records in batches, with the results of reading them one by one."""

from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import fake_redis_client, live_redis_client
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler
from taskflow.backends import redis as redis_backend
from taskflow.backends.redis import RedisPersistence
from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.persistence.models import DeadLetterRecord, EventRecord, ScheduleRecord
from taskflow.persistence.protocols import InvocationFilter

NOW = datetime(2026, 1, 1, tzinfo=UTC)
COUNT = 60


@pytest.fixture(params=["redis", pytest.param("redis-live", marks=pytest.mark.redis)])
async def persistence(request, monkeypatch):
    monkeypatch.setattr(redis_backend, "_READ_BATCH", 7, raising=False)
    if request.param == "redis":
        yield RedisPersistence(client=fake_redis_client())
        return
    async with live_redis_client() as (client, prefix):
        yield RedisPersistence(client=client, prefix=prefix)


@pytest.fixture
def round_trips(persistence, monkeypatch) -> list[str]:
    """One entry per round trip to the server from here on."""
    client, sent = persistence.client, []
    execute, pipeline = client.execute_command, client.pipeline

    async def counted_execute(*args, **kwargs):
        sent.append(args[0])
        return await execute(*args, **kwargs)

    def counted_pipeline(*args, **kwargs):
        pipe = pipeline(*args, **kwargs)
        run = pipe.execute

        async def counted_run(*a, **k):
            sent.append("pipeline")
            return await run(*a, **k)

        pipe.execute = counted_run
        return pipe

    monkeypatch.setattr(client, "execute_command", counted_execute)
    monkeypatch.setattr(client, "pipeline", counted_pipeline)
    return sent


STATES = (TaskState.SUCCEEDED, TaskState.QUEUED, TaskState.FAILED, TaskState.RUNNING)


def invocation(index: int) -> TaskInvocation:
    return TaskInvocation(
        id=f"inv-{index:03d}",
        task_name=f"task-{index % 3}",
        args=(index, NOW),
        queue=f"q{index % 2}",
        status=STATES[index % 4],
        # The last twenty share one creation time, so that ties are covered.
        created_at=NOW + timedelta(seconds=min(index, 40)),
        worker_id=f"w{index % 5}",
        tenant="acme" if index % 6 == 0 else None,
        correlation_id=f"corr-{index // 10}",
        schedule_id=f"sch-{index % 7}",
        workflow_id="wf" if index % 9 == 0 else None,
        tags=("nightly", "x") if index % 5 == 0 else (),
    )


FILTERS = {
    "none": (InvocationFilter(), lambda i: True),
    "status": (InvocationFilter(status=TaskState.QUEUED), lambda i: i % 4 == 1),
    "task": (InvocationFilter(task_name="task-1"), lambda i: i % 3 == 1),
    "queue": (InvocationFilter(queue="q1"), lambda i: i % 2 == 1),
    "worker": (InvocationFilter(worker_id="w2"), lambda i: i % 5 == 2),
    "tenant": (InvocationFilter(tenant="acme"), lambda i: i % 6 == 0),
    "correlation": (InvocationFilter(correlation_id="corr-2"), lambda i: i // 10 == 2),
    "schedule": (InvocationFilter(schedule_id="sch-3"), lambda i: i % 7 == 3),
    "workflow": (InvocationFilter(workflow_id="wf"), lambda i: i % 9 == 0),
    "tags": (InvocationFilter(tags=("nightly", "other")), lambda i: i % 5 == 0),
    "time": (
        InvocationFilter(since=NOW + timedelta(seconds=10), until=NOW + timedelta(seconds=20)),
        lambda i: 10 <= i <= 20,
    ),
    "status and queue": (
        InvocationFilter(status=TaskState.RUNNING, queue="q1", task_name="task-0"),
        lambda i: i % 4 == 3 and i % 3 == 0,
    ),
}


@pytest.mark.parametrize("name", FILTERS)
async def test_invocations_keep_their_filters_order_and_totals(persistence, name):
    for index in range(COUNT):
        await persistence.save_invocation(invocation(index))
    filter, matches = FILTERS[name]
    expected = [index for index in range(COUNT) if matches(index)]

    everything = await persistence.list_invocations(filter, limit=COUNT)
    assert everything.total == len(expected)
    assert sorted(inv.id for inv in everything.items) == [f"inv-{i:03d}" for i in expected]
    times = [inv.created_at for inv in everything.items]
    assert times == sorted(times, reverse=True)
    if name == "none":  # ties are listed by id
        assert [inv.id for inv in everything.items[:3]] == ["inv-040", "inv-041", "inv-042"]
    for found in everything.items:
        assert found.args == (int(found.id[-3:]), NOW)  # whole records

    page = await persistence.list_invocations(filter, limit=3, offset=2)
    assert page.total == len(expected)
    assert [inv.id for inv in page.items] == [inv.id for inv in everything.items[2:5]]
    beyond = await persistence.list_invocations(filter, limit=3, offset=1000)
    assert (list(beyond.items), beyond.total) == ([], len(expected))


async def test_a_record_that_stops_matching_while_listing_is_left_out(persistence, monkeypatch):
    for index in range(8):
        await persistence.save_invocation(invocation(index))
    read = persistence._read_hashes

    async def finish_before_the_page(keys, fields=()):
        if not fields:
            await persistence.transition_invocation(
                "inv-001",
                to_status=TaskState.CANCELLED,
                expected_from=frozenset({TaskState.QUEUED}),
            )
        return await read(keys, fields)

    monkeypatch.setattr(persistence, "_read_hashes", finish_before_the_page)
    page = await persistence.list_invocations(InvocationFilter(status=TaskState.QUEUED))
    assert [inv.id for inv in page.items] == ["inv-005"]


async def test_events_keep_their_filters_order_and_totals(persistence):
    for index in range(COUNT):
        await persistence.append_event(
            EventRecord(
                id=f"evt-{index:03d}",
                event_type=f"order.{index % 3}",
                payload_json=f'{{"n": {index}}}',
                occurred_at=NOW + timedelta(seconds=index),
                dead_letter=index % 4 == 0,
            )
        )

    async def listed(**filters):
        page = await persistence.list_events(limit=4, offset=1, **filters)
        return [int(event.id[-3:]) for event in page.items], page.total

    def expected(matches):
        found = [index for index in range(COUNT) if matches(index)]
        return found[1:5], len(found)

    assert await listed() == expected(lambda i: True)
    assert await listed(event_type="order.2") == expected(lambda i: i % 3 == 2)
    assert await listed(dead_letter=True) == expected(lambda i: i % 4 == 0)
    assert await listed(dead_letter=False) == expected(lambda i: i % 4 != 0)
    since = NOW + timedelta(seconds=30)
    assert await listed(since=since) == expected(lambda i: i >= 30)
    combined = await listed(since=since, event_type="order.0", dead_letter=True)
    assert combined == expected(lambda i: i >= 30 and i % 12 == 0)


async def save_dead_letters(persistence, count: int) -> None:
    for index in range(count):
        await persistence.save_dead_letter(
            DeadLetterRecord(
                id=f"dlq-{index:03d}",
                invocation_id=f"inv-{index}",
                task_name="t",
                queue="q",
                error="boom",
                exc_type="ValueError",
                attempts=1,
                created_at=NOW,
                archived=index % 3 == 0,
            )
        )


async def test_dead_letters_keep_their_filter_order_and_total(persistence):
    await save_dead_letters(persistence, COUNT)
    # Its process died between deleting the record and taking it off the list.
    await persistence.client.delete(persistence.key("dlq", "dlq-010"))

    for archived in (False, True, None):
        page = await persistence.list_dead_letters(limit=4, offset=1, archived=archived)
        expected = [
            f"dlq-{i:03d}"
            for i in reversed(range(COUNT))
            if i != 10 and (archived is None or (i % 3 == 0) is archived)
        ]
        assert page.total == len(expected)
        assert [letter.id for letter in page.items] == expected[1:5]


async def save_schedules(persistence, count: int) -> None:
    for index in range(count):
        await persistence.save_schedule(
            ScheduleRecord(
                id=f"sch-{index:03d}",
                task_name="t",
                trigger={"type": "interval", "seconds": 60},
                status=ScheduleStatus.PAUSED if index % 4 == 0 else ScheduleStatus.ACTIVE,
                next_run_at=None if index == 5 else NOW + timedelta(seconds=count - index),
            )
        )


async def test_schedules_keep_their_filter_order_and_total(persistence):
    await save_schedules(persistence, COUNT)
    by_due = [i for i in reversed(range(COUNT)) if i != 5] + [5]  # without a time: last
    for status in (None, ScheduleStatus.ACTIVE, ScheduleStatus.PAUSED):
        expected = [
            f"sch-{i:03d}"
            for i in by_due
            if status is None or (i % 4 == 0) is (status is ScheduleStatus.PAUSED)
        ]
        page = await persistence.list_schedules(status=status, limit=5, offset=2)
        assert page.total == len(expected)
        assert [record.id for record in page.items] == expected[2:7]
        everything = await persistence.list_schedules(status=status, limit=COUNT)
        assert [record.id for record in everything.items] == expected


async def test_lists_take_one_round_trip_per_batch(persistence, round_trips):
    for index in range(COUNT):
        await persistence.save_invocation(invocation(index))
        await persistence.append_event(
            EventRecord(id=f"evt-{index}", event_type="e", occurred_at=NOW)
        )
    await save_dead_letters(persistence, COUNT)
    await save_schedules(persistence, COUNT)
    batches = -(-COUNT // 7)

    async def cost(listing) -> int:
        round_trips.clear()
        await listing
        return len(round_trips)

    plain = InvocationFilter()
    by_schedule = InvocationFilter(schedule_id="sch-3")
    assert await cost(persistence.list_invocations(plain, limit=5)) == 3
    assert await cost(persistence.list_invocations(by_schedule, limit=5)) == 3 + batches
    assert await cost(persistence.list_events(limit=5)) == 2
    assert await cost(persistence.list_events(event_type="e", limit=5)) == 2 + batches
    assert await cost(persistence.list_dead_letters(limit=5)) == 2 + batches
    assert await cost(persistence.list_schedules(limit=5)) == 2 + batches


async def test_overlap_check_does_not_read_finished_runs(persistence, round_trips):
    """An active run older than 50 finished ones also counts."""
    scheduler = Scheduler(persistence=persistence, config=fast_config(builtin_worker=False))
    await scheduler.start()
    await scheduler._engine.stop()  # only the calls made below are counted
    try:
        [schedule] = [ScheduleRecord(id="sch-a", task_name="t", trigger={}, status="active")]

        async def run(index: int, status: TaskState) -> None:
            await persistence.save_invocation(
                TaskInvocation(
                    id=f"run-{index}",
                    task_name="t",
                    status=status,
                    schedule_id="sch-a",
                    created_at=NOW + timedelta(seconds=index),
                )
            )

        async def check() -> tuple[str, int]:
            round_trips.clear()
            decision = await scheduler._engine._resolve_overlap(schedule, policy_value="forbid")
            return decision, len(round_trips)

        for index in range(1, COUNT + 1):
            await run(index, TaskState.SUCCEEDED)
        assert await check() == ("dispatch", 1)  # nothing is active
        await run(0, TaskState.RUNNING)
        decision, trips = await check()
        assert decision == "skip"
        assert trips == 4  # ids, times, one batch of statuses, the record
    finally:
        await scheduler.stop(grace=0)
