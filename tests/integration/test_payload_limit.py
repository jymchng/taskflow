"""``payload_max_bytes``: new work is refused, accepted work is never lost."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, Step, Workflow
from taskflow._utils import utcnow
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.core.states import TaskState
from taskflow.exceptions import PayloadTooLargeError

LIMIT = 1_000
BIG = "x" * 5_000
REFUSED = rf"serialized task payload for \w+ is \d+ bytes, exceeding payload_max_bytes={LIMIT}"
LATER = timedelta(hours=1)


@pytest.fixture(params=["memory", "sqlite"])
async def scheduler(request: pytest.FixtureRequest, tmp_path: Path):
    backends: dict[str, Any] = {}
    if request.param == "sqlite":
        path = str(tmp_path / "taskflow.sqlite3")
        backends = {
            "queue": SQLiteQueue(path),
            "persistence": SQLitePersistence(path),
            "results": SQLiteResultStore(path),
            "coordination": SQLiteCoordination(path),
        }
    scheduler = Scheduler(config=fast_config(payload_max_bytes=LIMIT), **backends)
    scheduler.ran = ran = []
    scheduler.broken = True

    @scheduler.task(name="store")
    async def store(value: str = "") -> None:
        ran.append(len(value))

    @scheduler.task(name="flaky", retries=0)
    async def flaky(value: str = "") -> None:
        if scheduler.broken:
            raise RuntimeError("down")
        ran.append(len(value))

    @scheduler.task(name="produce")
    async def produce() -> str:
        return BIG

    await scheduler.start()
    yield scheduler
    await scheduler.stop(grace=1)


async def _settled(scheduler: Scheduler, task_id: str) -> TaskState:
    return await scheduler.task_handle(task_id).wait(timeout=20)


async def _fail_accepted(scheduler: Scheduler, value: str = BIG) -> str:
    """A failed ``flaky`` run accepted under a higher limit, since lowered."""
    scheduler.config.payload_max_bytes = 1_000_000
    handle = await scheduler.enqueue("flaky", value)
    assert await _settled(scheduler, handle.id) is TaskState.FAILED
    scheduler.config.payload_max_bytes = LIMIT
    return handle.id


async def _dead_letter(scheduler: Scheduler, task_id: str) -> str:
    while True:  # written just after the FAILED transition
        for record in (await scheduler.list_dead_letters()).items:
            if record.invocation_id == task_id:
                return record.id
        await asyncio.sleep(0.02)


async def _due_now(scheduler: Scheduler, schedule_id: str) -> None:
    record = await scheduler.get_schedule_record(schedule_id)
    record.next_run_at = utcnow()
    await scheduler.persistence.save_schedule(record)
    scheduler._note_schedule_saved(record)


# -- new work ---------------------------------------------------------------


@pytest.mark.parametrize(
    "create",
    [
        lambda s: s.enqueue("store", BIG),
        lambda s: s.enqueue("store", value=BIG),
        lambda s: s.enqueue("store", BIG, delay=60),
        lambda s: s.enqueue("store", BIG, idempotency_key="k"),
        lambda s: s.enqueue_at("store", BIG, at=utcnow() + LATER),
        lambda s: s.schedule_once("store", BIG, run_at=utcnow() + LATER),
        lambda s: s.schedule_interval("store", every=3600, args=(BIG,)),
        lambda s: s.schedule_cron("store", cron="0 0 1 1 *", kwargs={"value": BIG}),
        lambda s: s.run_workflow(Workflow(name="w", steps=[Step(task="store", args=(BIG,))])),
        lambda s: s.run_workflow(Workflow(name="w", steps=[Step(task="store")]), value=BIG),
        lambda s: s.run_workflow(
            Workflow(name="w", steps=[Step(task="store", map_over=["a", BIG])])
        ),
        lambda s: s.run_workflow(
            Workflow(
                name="w",
                steps=[
                    Step(task="store", compensation="store", compensation_kwargs={"value": BIG})
                ],
            )
        ),
    ],
    ids=[
        "args",
        "kwargs",
        "delay",
        "idempotent",
        "enqueue_at",
        "once",
        "interval",
        "cron",
        "workflow-step",
        "workflow-input",
        "workflow-map",
        "workflow-compensation",
    ],
)
async def test_oversized_new_work_is_refused_and_not_stored(scheduler, create) -> None:
    with pytest.raises(PayloadTooLargeError, match=REFUSED):
        await create(scheduler)
    assert (await scheduler.list_tasks()).items == []
    assert (await scheduler.list_schedules()).items == []
    assert (await scheduler.list_workflows()).items == []


async def test_limit_is_inclusive(scheduler) -> None:
    size = scheduler._payload_size("store", ("x" * 100,), {})
    scheduler.config.payload_max_bytes = size
    handle = await scheduler.enqueue("store", "x" * 100)
    assert await _settled(scheduler, handle.id) is TaskState.SUCCEEDED
    with pytest.raises(PayloadTooLargeError):
        await scheduler.enqueue("store", "x" * 101)


async def test_added_workflow_step_is_refused(scheduler) -> None:
    workflow = Workflow(name="w", steps=[Step(wait_for_event="go", name="wait")])
    handle = await scheduler.run_workflow(workflow)
    with pytest.raises(PayloadTooLargeError, match=REFUSED):
        await scheduler.add_workflow_step(handle.id, Step(task="store", args=(BIG,)))
    assert len((await scheduler.get_workflow(handle.id))["definition"]["steps"]) == 1


@pytest.mark.parametrize("on_failure", ["fail_workflow", "continue"])
async def test_step_fed_an_oversized_result_fails(scheduler, on_failure) -> None:
    steps = [
        Step(task="produce", name="a"),
        Step(task="store", name="b", on_failure=on_failure),
    ]
    handle = await scheduler.run_workflow(Workflow(name="w", steps=steps))
    state = await handle.wait(timeout=20, poll=0.05)
    step = state["state"]["steps"]["b"]
    assert state["status"] == ("failed" if on_failure == "fail_workflow" else "completed")
    assert step["status"] == "failed"
    assert f"exceeding payload_max_bytes={LIMIT}" in step["error"]
    assert scheduler.ran == []


async def test_waiting_task_refuses_an_oversized_event(scheduler) -> None:
    waiting = Step(task="store", name="wait", wait_for_event="go")
    # The event replaces the workflow inputs, so those are not counted.
    handle = await scheduler.run_workflow(Workflow(name="w", steps=[waiting]), unused=BIG)
    await scheduler.emit_event("go", {"text": BIG})
    state = await handle.wait(timeout=20, poll=0.05)
    assert state["status"] == "failed"
    step = state["state"]["steps"]["wait"]
    assert f"exceeding payload_max_bytes={LIMIT}" in step["error"]
    assert scheduler.ran == []


async def test_schedule_over_the_limit_reports_a_failed_run(scheduler) -> None:
    scheduler.config.payload_max_bytes = 1_000_000
    schedule = await scheduler.schedule_interval("store", every=3600, args=(BIG,))
    scheduler.config.payload_max_bytes = LIMIT
    failures: list[Any] = []
    scheduler.subscribe(failures.append, "TaskFailed")
    await _due_now(scheduler, schedule.id)

    async with asyncio.timeout(20):
        while (await scheduler.get_schedule_record(schedule.id)).run_count == 0:
            await asyncio.sleep(0.02)
    (run,) = (await scheduler.list_tasks()).items
    assert run.schedule_id == schedule.id
    assert run.status is TaskState.FAILED
    assert run.finished_at is not None
    assert f"exceeding payload_max_bytes={LIMIT}" in run.last_error
    assert [event.invocation_id for event in failures] == [run.id]
    assert (await scheduler.get_schedule_record(schedule.id)).next_run_at > utcnow()

    with pytest.raises(PayloadTooLargeError, match=REFUSED):
        await scheduler.retry_task(run.id)
    scheduler.config.payload_max_bytes = 1_000_000
    await scheduler.retry_task(run.id)
    assert await _settled(scheduler, run.id) is TaskState.SUCCEEDED
    assert scheduler.ran == [len(BIG)]


async def test_oversized_dead_letter_override_changes_nothing(scheduler) -> None:
    task_id = await _fail_accepted(scheduler, "small")
    dead_letter = await _dead_letter(scheduler, task_id)
    with pytest.raises(PayloadTooLargeError, match=REFUSED):
        await scheduler.retry_dead_letter(dead_letter, kwargs_override={"value": BIG})
    invocation = await scheduler.get_task(task_id)
    assert (invocation.status, invocation.kwargs) == (TaskState.FAILED, {})
    assert await _dead_letter(scheduler, task_id) == dead_letter


# -- accepted work, limit lowered since ---------------------------------------


async def test_manual_retry_ignores_a_lowered_limit(scheduler) -> None:
    task_id = await _fail_accepted(scheduler)
    scheduler.broken = False
    await scheduler.retry_task(task_id)
    assert await _settled(scheduler, task_id) is TaskState.SUCCEEDED


@pytest.mark.parametrize("override", [None, {"unused": 1}], ids=["as-is", "override"])
async def test_dead_letter_retry_ignores_a_lowered_limit(scheduler, override) -> None:
    task_id = await _fail_accepted(scheduler)
    dead_letter = await _dead_letter(scheduler, task_id)
    scheduler.broken = False
    if override:  # grows the payload: refused, and still there to retry unchanged
        with pytest.raises(PayloadTooLargeError):
            await scheduler.retry_dead_letter(dead_letter, kwargs_override=override)
    await scheduler.retry_dead_letter(dead_letter)
    assert await _settled(scheduler, task_id) is TaskState.SUCCEEDED


async def test_bulk_dead_letter_retry_ignores_a_lowered_limit(scheduler) -> None:
    task_id = await _fail_accepted(scheduler)
    dead_letter = await _dead_letter(scheduler, task_id)
    scheduler.broken = False
    assert await scheduler.bulk_retry_dead_letters() == [dead_letter]
    assert await _settled(scheduler, task_id) is TaskState.SUCCEEDED


async def test_automatic_retry_ignores_a_lowered_limit(scheduler) -> None:
    attempts = 0

    @scheduler.task(name="second_time", retries=1)
    async def second_time(value: str) -> None:
        nonlocal attempts
        attempts += 1
        scheduler.config.payload_max_bytes = LIMIT
        if attempts == 1:
            raise RuntimeError("again")

    scheduler.config.payload_max_bytes = 1_000_000
    handle = await scheduler.enqueue("second_time", BIG)
    assert await _settled(scheduler, handle.id) is TaskState.SUCCEEDED
    assert attempts == 2


async def test_pending_one_shot_ignores_a_lowered_limit(scheduler) -> None:
    scheduler.config.payload_max_bytes = 1_000_000
    handle = await scheduler.schedule_once("store", BIG, run_at=utcnow() + timedelta(seconds=2))
    scheduler.config.payload_max_bytes = LIMIT
    assert await _settled(scheduler, handle.id) is TaskState.SUCCEEDED


async def test_idempotent_replay_ignores_a_lowered_limit(scheduler) -> None:
    scheduler.config.payload_max_bytes = 1_000_000
    first = await scheduler.enqueue("store", BIG, idempotency_key="k")
    scheduler.config.payload_max_bytes = LIMIT
    assert (await scheduler.enqueue("store", BIG, idempotency_key="k")).id == first.id


@pytest.mark.parametrize("fanout", [False, True], ids=["step", "map"])
async def test_workflow_node_retry_ignores_a_lowered_limit(scheduler, fanout) -> None:
    step = Step(task="flaky", map_over=[BIG]) if fanout else Step(task="flaky", args=(BIG,))
    scheduler.config.payload_max_bytes = 1_000_000
    handle = await scheduler.run_workflow(Workflow(name="w", steps=[step]))
    assert (await handle.wait(timeout=20, poll=0.05))["status"] == "failed"
    scheduler.config.payload_max_bytes = LIMIT
    scheduler.broken = False
    assert await scheduler.retry_workflow(handle.id)
    assert (await handle.wait(timeout=20, poll=0.05))["status"] == "completed"


async def test_compensation_ignores_a_lowered_limit(scheduler) -> None:
    @scheduler.task(name="lower_then_fail", retries=0)
    async def lower_then_fail() -> None:
        scheduler.config.payload_max_bytes = LIMIT
        raise RuntimeError("down")

    def undo(name: str, **step: Any) -> Step:
        return Step(name=name, compensation="store", compensation_kwargs={"value": BIG}, **step)

    scheduler.config.payload_max_bytes = 1_000_000
    steps = [
        undo("a", task="store"),
        undo("b", task="store"),
        Step(name="c", task="lower_then_fail"),
    ]
    handle = await scheduler.run_workflow(Workflow(name="w", steps=steps))
    state = await handle.wait(timeout=20, poll=0.05)
    assert state["state"]["compensated"] is True
    assert scheduler.ran == [0, 0, len(BIG), len(BIG)]


async def test_unencodable_arguments_still_work_in_memory() -> None:
    """The limit measures what it can and leaves the rest to the backend."""
    scheduler = Scheduler(config=fast_config())
    seen: list[Any] = []

    @scheduler.task(name="keep")
    async def keep(value: Any) -> None:
        seen.append(value)

    await scheduler.start()
    marker = object()
    handle = await scheduler.enqueue("keep", marker)
    assert await _settled(scheduler, handle.id) is TaskState.SUCCEEDED
    assert seen == [marker]
    await scheduler.stop(grace=1)
