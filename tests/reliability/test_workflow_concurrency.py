"""Workflow transitions under concurrent completions, crashes and old documents.

No worker runs unless a test starts one: invocations are finished by hand so
that every interleaving is explicit. Both schedulers share one SQLite file.
"""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import AsyncIterator
from typing import Any

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, Step, Workflow
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.core.states import TaskState
from taskflow.exceptions import TaskNotFoundError
from taskflow.persistence.protocols import InvocationFilter
from taskflow.worker.worker import Worker
from taskflow.workflow import ParallelGroup, runtime

TASKS = ("a", "b", "c", "undo_a", "undo_b", "join")


@pytest.fixture
async def pair(tmp_path: Any) -> AsyncIterator[tuple[Scheduler, Scheduler]]:
    path = tmp_path / "workflows.sqlite3"

    async def body(*args: Any) -> None: ...

    schedulers = []
    for _ in range(2):
        scheduler = Scheduler(
            config=fast_config(builtin_worker=False, engine_enabled=False),
            queue=SQLiteQueue(path),
            persistence=SQLitePersistence(path),
            results=SQLiteResultStore(path),
            coordination=SQLiteCoordination(path),
        )
        for name in TASKS:
            scheduler.register(body, name=name)
        await scheduler.start()
        schedulers.append(scheduler)
    yield schedulers[0], schedulers[1]
    for scheduler in schedulers:
        await scheduler.stop(grace=1.0)


async def _enqueued(scheduler: Scheduler) -> Counter[str]:
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    return Counter(invocation.task_name for invocation in page.items)


async def _finish(scheduler: Scheduler, task: str, status: TaskState = TaskState.SUCCEEDED) -> None:
    """Finish a task's invocations without telling the workflow."""
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    for invocation in page.items:
        if invocation.task_name == task:
            await scheduler.persistence.save_invocation(invocation.copy_with(status=status))


async def _advance_everywhere(
    pair: tuple[Scheduler, ...], workflow_id: str, times: int = 5
) -> None:
    await asyncio.gather(*(s._workflows.advance(workflow_id) for s in pair * times))


def _crash_before_enqueue(monkeypatch: pytest.MonkeyPatch, scheduler: Scheduler) -> None:
    """The process dies after its save won and before any side effect."""

    async def died(*args: Any) -> None: ...

    monkeypatch.setattr(scheduler._workflows, "_run_effects", died)


# -- concurrent completions ----------------------------------------------------
async def test_concurrent_advances_enqueue_each_step_once(pair) -> None:
    first, _ = pair
    group = ParallelGroup([Step(task="a"), Step(task="b", map_over=[1, 2, 3])])
    handle = await first.run_workflow(Workflow(steps=[group, Step(task="join")]))
    await _advance_everywhere(pair, handle.id)
    assert await _enqueued(first) == {"a": 1, "b": 3}

    await _finish(first, "a")
    await _finish(first, "b")
    await _advance_everywhere(pair, handle.id)
    assert await _enqueued(first) == {"a": 1, "b": 3, "join": 1}

    await _finish(first, "join")
    await _advance_everywhere(pair, handle.id)
    assert (await handle.status())["status"] == "completed"


async def test_concurrent_advances_compensate_each_step_once(pair) -> None:
    first, _ = pair
    handle = await first.run_workflow(
        Workflow(
            steps=[
                Step(task="a", compensation="undo_a"),
                Step(task="b", compensation="undo_b"),
                Step(task="c"),
            ]
        )
    )
    for task in ("a", "b"):
        await _finish(first, task)
        await _advance_everywhere(pair, handle.id)
    await _finish(first, "c", TaskState.FAILED)
    await _advance_everywhere(pair, handle.id)
    assert (await _enqueued(first))["undo_b"] == 1
    assert (await _enqueued(first))["undo_a"] == 0  # strictly one at a time

    for task in ("undo_b", "undo_a"):
        await _finish(first, task)
        await _advance_everywhere(pair, handle.id)
    assert await _enqueued(first) == {"a": 1, "b": 1, "c": 1, "undo_a": 1, "undo_b": 1}
    state = await handle.status()
    assert state["status"] == "failed" and state["state"]["compensated"] is True


async def test_two_workers_on_one_store_run_a_join_once(pair) -> None:
    ran: Counter[str] = Counter()

    async def member(*args: Any) -> None:
        ran["member"] += 1
        await asyncio.sleep(0.01)

    async def last(*args: Any) -> None:
        ran["last"] += 1

    workers = []
    for scheduler in pair:
        scheduler.register(member, name="member")
        scheduler.register(last, name="last")
        worker = Worker(scheduler=scheduler, queues=("default",), concurrency=8, poll_timeout=0.02)
        await worker.start()
        workers.append(worker)
    try:
        group = ParallelGroup([Step(task="member") for _ in range(8)])
        for _ in range(3):
            handle = await pair[0].run_workflow(Workflow(steps=[group, Step(task="last")]))
            assert (await handle.wait(timeout=10, poll=0.02))["status"] == "completed"
        await asyncio.sleep(0.3)
        assert ran == {"member": 24, "last": 3}
    finally:
        for worker in workers:
            await worker.stop(grace=1.0)


async def test_cancel_wins_over_a_concurrent_advance(pair) -> None:
    first, second = pair
    handle = await first.run_workflow(Workflow(steps=[Step(task="a"), Step(task="join")]))
    await _finish(first, "a")
    await asyncio.gather(first.cancel_workflow(handle.id), second._workflows.advance(handle.id))
    state = await handle.status()
    assert state["status"] == "cancelled"
    assert state["state"]["steps"]["join"]["status"] == "cancelled"


# -- crashes -------------------------------------------------------------------
async def test_crash_between_save_and_enqueue_neither_loses_nor_repeats(pair, monkeypatch) -> None:
    first, second = pair
    handle = await first.run_workflow(
        Workflow(steps=[Step(task="a"), Step(task="b", map_over=[1, 2]), Step(task="join")])
    )
    for before, crashed, expected in (("a", "b", 2), ("b", "join", 1)):
        await _finish(first, before)
        with monkeypatch.context() as patch:
            _crash_before_enqueue(patch, first)
            await first._workflows.advance(handle.id)
        info = (await handle.status())["state"]["steps"][crashed]
        reserved = {slot["invocation_id"] for slot in info.get("fanout") or [info]}
        assert info["status"] == "running" and None not in reserved

        # Within the lease the owner may still be enqueuing: hands off.
        await _advance_everywhere(pair, handle.id)
        assert (await _enqueued(first))[crashed] == 0

        with monkeypatch.context() as patch:
            _expire_leases(patch)
            await second._workflows.recover()
        assert (await _enqueued(first))[crashed] == expected
        for invocation_id in reserved:  # the same ids, not new ones
            assert await first.persistence.get_invocation(invocation_id) is not None

        with monkeypatch.context() as patch:
            _expire_leases(patch)
            await _advance_everywhere(pair, handle.id)
        assert (await _enqueued(first))[crashed] == expected


def _expire_leases(patch: pytest.MonkeyPatch) -> None:
    """Every reservation made more than 50 ms ago has expired."""
    import time

    time.sleep(0.06)
    patch.setattr(runtime, "_DISPATCH_LEASE_SECONDS", 0.05)


async def test_compensation_survives_a_crash(pair, monkeypatch) -> None:
    first, second = pair
    handle = await first.run_workflow(
        Workflow(steps=[Step(task="a", compensation="undo_a"), Step(task="b")])
    )
    await _finish(first, "a")
    await first._workflows.advance(handle.id)
    await _finish(first, "b", TaskState.FAILED)
    with monkeypatch.context() as patch:
        _crash_before_enqueue(patch, first)
        await first._workflows.advance(handle.id)
    await second._workflows.advance(handle.id)
    state = await handle.status()
    assert state["status"] == "compensating"  # not skipped as "unknown"
    assert (await _enqueued(first))["undo_a"] == 0
    with monkeypatch.context() as patch:
        _expire_leases(patch)
        await second._workflows.recover()
    assert (await _enqueued(first))["undo_a"] == 1


async def test_failed_enqueue_is_retried_after_the_lease(pair, monkeypatch) -> None:
    first, second = pair
    handle = await first.run_workflow(Workflow(steps=[Step(task="a"), Step(task="join")]))
    await _finish(first, "a")

    async def outage(*args: Any, **kwargs: Any) -> None:
        raise ConnectionError("broker down")

    with monkeypatch.context() as patch:
        patch.setattr(first, "enqueue", outage)
        with pytest.raises(ConnectionError):
            await first._workflows.advance(handle.id)
    with monkeypatch.context() as patch:
        _expire_leases(patch)
        await second._workflows.recover()
    assert await _enqueued(first) == {"a": 1, "join": 1}


# -- payloads over the limit ------------------------------------------------------
@pytest.mark.parametrize("fanout", [False, True], ids=["step", "map"])
async def test_refused_payload_fails_its_step_once(pair, fanout) -> None:
    """A limit lowered while the workflow waits: no reservation is left behind."""
    first, _ = pair
    big = "x" * 5_000
    refused = Step(task="b", map_over=["ok", big]) if fanout else Step(task="b", args=(big,))
    handle = await first.run_workflow(Workflow(steps=[Step(task="a"), refused]))
    failures: list[Any] = []
    for scheduler in pair:
        scheduler.config.payload_max_bytes = 1_000
        scheduler.subscribe(failures.append, "WorkflowStepFailed")
    await _finish(first, "a")
    await _advance_everywhere(pair, handle.id)

    state = await handle.status()
    step = state["state"]["steps"]["b"]
    assert (state["status"], step["status"]) == ("failed", "failed")
    assert "exceeding payload_max_bytes=1000" in step["error"]
    slot = step["fanout"][1] if fanout else step
    assert slot["invocation_id"] is None and "reserved_at" not in slot
    assert len(failures) == 1
    assert await _enqueued(first) == ({"a": 1, "b": 1} if fanout else {"a": 1})


async def test_crash_before_failing_a_refused_step_is_recovered(pair, monkeypatch) -> None:
    first, second = pair
    steps = [Step(task="a"), Step(task="b", args=("x" * 5_000,))]
    handle = await first.run_workflow(Workflow(steps=steps))
    for scheduler in pair:
        scheduler.config.payload_max_bytes = 1_000

    async def died(*args: Any) -> None: ...

    monkeypatch.setattr(first._workflows, "_fail_refused", died)
    await _finish(first, "a")
    await first._workflows.advance(handle.id)
    assert (await handle.status())["state"]["steps"]["b"]["status"] == "running"

    await second._workflows.recover()  # the lease has not expired
    assert (await handle.status())["status"] == "running"
    _expire_leases(monkeypatch)
    await second._workflows.recover()
    assert (await handle.status())["status"] == "failed"
    assert await _enqueued(first) == {"a": 1}


async def test_retried_step_stays_accepted_across_a_crash(pair, monkeypatch) -> None:
    first, second = pair
    handle = await first.run_workflow(Workflow(steps=[Step(task="b", args=("x" * 5_000,))]))
    await _finish(first, "b", TaskState.FAILED)
    await first._workflows.advance(handle.id)
    for scheduler in pair:
        scheduler.config.payload_max_bytes = 1_000
    with monkeypatch.context() as patch:
        _crash_before_enqueue(patch, first)
        assert await first.retry_workflow(handle.id)
    _expire_leases(monkeypatch)
    await second._workflows.recover()
    assert await _enqueued(first) == {"b": 2}


async def test_engine_recovers_a_lost_completion_event(tmp_path, monkeypatch) -> None:
    """The worker dies after acking the last member and before advancing."""
    scheduler = Scheduler(config=fast_config(cleanup_interval=0.1))
    ran: list[str] = []

    async def step(*args: Any) -> None:
        ran.append("x")

    scheduler.register(step, name="step")

    async def lost(workflow_id: str) -> None: ...

    monkeypatch.setattr(scheduler, "_advance_workflow", lost)
    await scheduler.start()
    try:
        handle = await scheduler.run_workflow(
            Workflow(steps=[Step(task="step"), Step(task="step")])
        )
        assert (await handle.wait(timeout=5, poll=0.02))["status"] == "completed"
        assert len(ran) == 2
    finally:
        await scheduler.stop(grace=1.0)


async def test_recovery_visits_every_workflow_in_batches(pair) -> None:
    first, second = pair
    handles = [await first.run_workflow(Workflow(steps=[Step(task="a")])) for _ in range(5)]
    visited: list[str] = []

    async def spy(workflow_id: str) -> None:
        visited.append(workflow_id)

    second._workflows.advance = spy  # type: ignore[method-assign]
    for expected in (2, 4, 5, 7):
        await second._workflows.recover(limit=2)
        assert len(visited) == expected
    assert set(visited) == {handle.id for handle in handles}


# -- other callers -------------------------------------------------------------
async def test_failed_start_leaves_nothing_to_recover(pair) -> None:
    first, _ = pair
    with pytest.raises(TaskNotFoundError):
        await first.run_workflow(
            Workflow(steps=[ParallelGroup([Step(task="a"), Step(task="missing")])])
        )
    [document] = (await first.list_workflows()).items
    assert document["status"] == "cancelled"
    [invocation] = (await first.persistence.list_invocations(InvocationFilter(), limit=10)).items
    assert invocation.status is TaskState.CANCELLED


async def test_step_follows_the_invocation_its_idempotency_key_resolves_to(pair) -> None:
    first, _ = pair
    existing = await first.enqueue("a", idempotency_key="k")
    await _finish(first, "a")
    handle = await first.run_workflow(
        Workflow(steps=[Step(task="a", kwargs={"idempotency_key": "k"}, name="a")])
    )
    state = await handle.status()
    assert state["state"]["steps"]["a"]["invocation_id"] == existing.id
    assert state["status"] == "completed"


# -- documents written by the previous version ---------------------------------
def _strip(document: dict[str, Any]) -> dict[str, Any]:
    document.pop("revision", None)
    for info in document["state"]["steps"].values():
        info.pop("reserved_at", None)
        for member in info.get("fanout") or ():
            member.pop("reserved_at", None)
    return document


async def _downgrade(scheduler: Scheduler, workflow_id: str) -> None:
    """Rewrite the stored row the way 0.3.0 wrote it."""
    document = _strip(await scheduler.get_workflow(workflow_id))
    scheduler.persistence._db.execute(
        "UPDATE workflows SET document_json=? WHERE id=?", (json.dumps(document), workflow_id)
    )


async def test_document_without_revision_keeps_working(pair) -> None:
    first, _ = pair
    group = ParallelGroup([Step(task="a"), Step(task="b", map_over=[1, 2])])
    handle = await first.run_workflow(Workflow(steps=[group, Step(task="join")]))
    await _downgrade(first, handle.id)
    assert "revision" not in await handle.status()

    await _finish(first, "a")
    await _finish(first, "b")
    await _advance_everywhere(pair, handle.id)
    assert await _enqueued(first) == {"a": 1, "b": 2, "join": 1}
    await _downgrade(first, handle.id)
    await _finish(first, "join")
    await _advance_everywhere(pair, handle.id)
    assert (await handle.status())["status"] == "completed"


async def test_old_step_whose_invocation_is_gone_is_not_run_again(pair, monkeypatch) -> None:
    first, _ = pair
    handle = await first.run_workflow(Workflow(steps=[Step(task="a", name="a")]))
    await _downgrade(first, handle.id)
    first.persistence._db.execute("DELETE FROM invocations", ())
    _expire_leases(monkeypatch)
    await _advance_everywhere(pair, handle.id)
    assert await _enqueued(first) == {}


# -- cancellation between reserving and enqueuing (#279) -------------------------
def _before_first_enqueue(
    monkeypatch: pytest.MonkeyPatch, scheduler: Scheduler, action: Any
) -> None:
    """Run *action* after the reservation was saved and before it is enqueued."""
    enqueue = scheduler.enqueue
    pending = [action]

    async def stalled(*args: Any, **kwargs: Any) -> Any:
        if pending:
            await pending.pop()()
        return await enqueue(*args, **kwargs)

    monkeypatch.setattr(scheduler, "enqueue", stalled)


async def _only_workflow(scheduler: Scheduler) -> str:
    page = await scheduler.persistence.list_workflows()
    return str(page.items[0]["id"])


async def _statuses(scheduler: Scheduler) -> dict[str, TaskState]:
    page = await scheduler.persistence.list_invocations(InvocationFilter(), limit=1000)
    return {invocation.task_name: invocation.status for invocation in page.items}


async def test_step_enqueued_after_a_cancel_does_not_run(pair, monkeypatch) -> None:
    first, second = pair

    async def cancel() -> None:
        assert await second.cancel_workflow(await _only_workflow(second)) is True

    _before_first_enqueue(monkeypatch, first, cancel)
    handle = await first.run_workflow(Workflow(steps=[Step(task="a"), Step(task="b")]))
    assert await _statuses(first) == {"a": TaskState.CANCELLED}
    state = await handle.status()
    assert state["status"] == "cancelled"
    assert state["state"]["steps"]["a"]["status"] == "cancelled"


async def test_map_stops_enqueuing_after_a_cancel(pair, monkeypatch) -> None:
    first, second = pair
    monkeypatch.setattr(runtime, "_CANCEL_CHECK_SECONDS", 0.0, raising=False)

    async def cancel() -> None:
        assert await second.cancel_workflow(await _only_workflow(second)) is True

    _before_first_enqueue(monkeypatch, first, cancel)
    await first.run_workflow(Workflow(steps=[Step(task="a", map_over=list(range(5)))]))
    # The first member was past its check; it is cancelled afterwards.
    assert await _enqueued(first) == {"a": 1}
    assert await _statuses(first) == {"a": TaskState.CANCELLED}


async def test_step_enqueued_after_the_workflow_failed_does_not_run(pair, monkeypatch) -> None:
    first, second = pair
    group = ParallelGroup([Step(task="a"), Step(task="b")])
    handle = await first.run_workflow(Workflow(steps=[group, Step(task="c", depends_on=("a",))]))
    await _finish(first, "a")

    async def fail() -> None:
        await _finish(second, "b", TaskState.FAILED)
        await second._workflows.advance(handle.id)

    _before_first_enqueue(monkeypatch, first, fail)
    await first._workflows.advance(handle.id)
    assert (await handle.status())["status"] == "failed"
    assert (await _statuses(first))["c"] is TaskState.CANCELLED


async def test_cancel_check_leaves_finished_steps_alone(pair, monkeypatch) -> None:
    first, second = pair
    handle = await first.run_workflow(Workflow(steps=[Step(task="a"), Step(task="b")]))
    await _finish(first, "a")
    enqueue = first.enqueue

    async def finishes_at_once(*args: Any, **kwargs: Any) -> Any:
        enqueued = await enqueue(*args, **kwargs)
        await _finish(second, "b")
        await second._workflows.advance(handle.id)
        return enqueued

    monkeypatch.setattr(first, "enqueue", finishes_at_once)
    await first._workflows.advance(handle.id)
    assert (await handle.status())["status"] == "completed"
    assert await _statuses(first) == {"a": TaskState.SUCCEEDED, "b": TaskState.SUCCEEDED}


async def test_recovery_does_not_enqueue_for_a_cancelled_workflow(pair, monkeypatch) -> None:
    first, second = pair
    with monkeypatch.context() as crashing:
        _crash_before_enqueue(crashing, first)
        handle = await first.run_workflow(Workflow(steps=[Step(task="a")]))
    assert await handle.cancel() is True
    monkeypatch.setattr(runtime, "_DISPATCH_LEASE_SECONDS", 0.0)
    await second._workflows.recover()
    assert await _enqueued(second) == {}


# -- the start -------------------------------------------------------------------
async def test_start_takes_two_write_transactions(pair) -> None:
    """One for the workflow with its reservation, one for the invocation."""
    first, _ = pair
    db = first.persistence._db
    statements: list[str] = []
    db._conn.set_trace_callback(statements.append)
    await first.run_workflow(Workflow(steps=[Step(task="a"), Step(task="b")]))
    db._conn.set_trace_callback(None)
    assert sum(s.startswith("BEGIN") for s in statements) == 2


async def test_first_visible_state_holds_the_reservations(pair, monkeypatch) -> None:
    """Nobody can find a started workflow whose first steps look unclaimed."""
    first, second = pair
    save = first.persistence.save_workflow_state

    async def save_and_race(workflow_id: str, *args: Any, **kwargs: Any) -> bool:
        saved = await save(workflow_id, *args, **kwargs)
        document = await second.persistence.get_workflow_state(workflow_id)
        step = document["state"]["steps"]["a"]
        assert step["status"] == "running" and step["invocation_id"] and step["reserved_at"]
        await second._workflows.advance(workflow_id)  # a recovery pass elsewhere
        return saved

    monkeypatch.setattr(first.persistence, "save_workflow_state", save_and_race)
    await first.run_workflow(Workflow(steps=[Step(task="a", name="a")]))
    assert await _enqueued(first) == {"a": 1}


async def test_cancel_between_the_first_save_and_the_enqueue(pair, monkeypatch) -> None:
    first, second = pair
    save = first.persistence.save_workflow_state

    async def save_then_cancel(workflow_id: str, *args: Any, **kwargs: Any) -> bool:
        saved = await save(workflow_id, *args, **kwargs)
        await second._workflows.cancel(workflow_id)
        return saved

    monkeypatch.setattr(first.persistence, "save_workflow_state", save_then_cancel)
    handle = await first.run_workflow(Workflow(steps=[Step(task="a")]))
    assert (await handle.status())["status"] == "cancelled"
    page = await first.persistence.list_invocations(InvocationFilter(), limit=10)
    assert [i.status for i in page.items] == [TaskState.CANCELLED]
