"""An attempt gives back every concurrency slot it took, however it ends (#388)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler
from taskflow.backends.memory import MemoryCoordination
from taskflow.backends.sqlite import SQLiteCoordination
from taskflow.core.states import TaskState
from taskflow.core.task import RateLimitSpec, TaskDefinition
from taskflow.limits.concurrency import LimitsEnforcer

BACKENDS = ["local", "distributed", "sqlite"]
QUEUE, GLOBAL, TASK = "taskflow:conc:queue:q", "taskflow:conc:global", "taskflow:conc:task:limited"
RATE = "taskflow:rate:limited"


async def _noop() -> None: ...


LIMITED = TaskDefinition(
    func=_noop,
    name="limited",
    max_concurrency=1,
    rate_limit=RateLimitSpec(limit=1, window=3600.0, algorithm="token_bucket"),
)


@pytest.fixture
async def limits(request: pytest.FixtureRequest, tmp_path: Any) -> Any:
    sqlite = request.param == "sqlite"
    coordination: Any = (
        SQLiteCoordination(tmp_path / "c.sqlite3") if sqlite else MemoryCoordination()
    )
    yield LimitsEnforcer(
        coordination=coordination,
        distributed=request.param != "local",
        queue_limits={"q": 1},
        global_limit=1,
        rate_wait_timeout=0.05,
        poll_interval=0.01,
    )
    await coordination.close()


async def _acquire(limits: LimitsEnforcer, execution_id: str) -> Any:
    slots = limits.slots(execution_id)
    try:
        await slots.acquire(LIMITED, queue="q")
    except BaseException:
        await slots.release()
        raise
    return slots


async def _refill(limits: LimitsEnforcer) -> None:
    """Give the rate limit its token back."""
    coordination = limits._coordination
    await coordination.token_bucket_take(
        RATE, capacity=1, refill_rate=0.0, now=await coordination.now(), cost=-1
    )


async def _assert_all_free(limits: LimitsEnforcer) -> None:
    """Exactly one attempt fits: nothing leaked, and nothing was released twice."""
    await _refill(limits)
    slots = await asyncio.wait_for(_acquire(limits, "after"), timeout=30)
    for wait in (
        limits.acquire_queue_slot("q", "x"),
        limits.acquire_global_slot("x"),
        limits.acquire_task_slot(LIMITED, "x"),
    ):
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(wait, timeout=0.05)
    await slots.release()


@pytest.mark.parametrize("limits", BACKENDS, indirect=True)
@pytest.mark.parametrize("taken", ["queue", "global", "rate", "task"])
@pytest.mark.parametrize("how", ["cancelled", "failed"])
async def test_an_interrupted_acquire_keeps_nothing(
    limits: LimitsEnforcer, monkeypatch: pytest.MonkeyPatch, taken: str, how: str
) -> None:
    step = f"acquire_{taken}_{'token' if taken == 'rate' else 'slot'}"
    if how == "failed":

        async def refuse(*_: Any, **__: Any) -> None:
            raise ConnectionError("backend down")

        with monkeypatch.context() as patch:
            patch.setattr(limits, step, refuse)
            with pytest.raises(ConnectionError):
                await _acquire(limits, "interrupted")
    else:
        # Someone else holds what this step needs, so the attempt waits there.
        hold: dict[str, Callable[[], Any]] = {
            "queue": lambda: limits.acquire_queue_slot("q", "other"),
            "global": lambda: limits.acquire_global_slot("other"),
            "rate": lambda: limits.acquire_rate_token(LIMITED),
            "task": lambda: limits.acquire_task_slot(LIMITED, "other"),
        }
        limits._rate_wait_timeout = 60.0
        await hold[taken]()
        reached = asyncio.Event()
        original = getattr(limits, step)

        async def observed(*args: Any, **kwargs: Any) -> None:
            reached.set()
            await original(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(limits, step, observed)
            attempt = asyncio.create_task(_acquire(limits, "interrupted"))
            await reached.wait()
            await asyncio.sleep(0.03)
            assert not attempt.done()
            attempt.cancel()
            with pytest.raises(asyncio.CancelledError):
                await attempt
        if taken == "queue":
            await limits.release_queue_slot("q", "other")
        elif taken == "global":
            await limits.release_global_slot("other")
        elif taken == "task":
            await limits.release_task_slot(LIMITED, "other")
    await _assert_all_free(limits)


@pytest.mark.parametrize("key", [QUEUE, GLOBAL, TASK])
@pytest.mark.parametrize("method", ["lease_set_add", "lease_set_count"])
@pytest.mark.parametrize("limits", ["distributed", "sqlite"], indirect=True)
async def test_cancel_while_the_backend_grants_a_slot(
    limits: LimitsEnforcer, monkeypatch: pytest.MonkeyPatch, method: str, key: str
) -> None:
    coordination = limits._coordination
    original = getattr(coordination, method)
    started, answer = asyncio.Event(), asyncio.Event()

    async def slow(name: str, *args: Any, **kwargs: Any) -> Any:
        if name != key:
            return await original(name, *args, **kwargs)

        async def on_the_server() -> Any:
            started.set()
            await answer.wait()
            return await original(name, *args, **kwargs)

        # Like a database call: cancelling the caller does not undo it.
        return await asyncio.shield(asyncio.create_task(on_the_server()))

    with monkeypatch.context() as patch:
        patch.setattr(coordination, method, slow)
        attempt = asyncio.create_task(_acquire(limits, "interrupted"))
        await started.wait()
        attempt.cancel()
        await asyncio.sleep(0)
        answer.set()
        with pytest.raises(asyncio.CancelledError):
            await attempt
        await asyncio.sleep(0.02)
    await _assert_all_free(limits)


async def test_cancel_in_the_moment_a_local_slot_is_granted() -> None:
    limits = LimitsEnforcer(queue_limits={"q": 1}, global_limit=1)
    await limits.acquire_queue_slot("q", "other")
    attempt = asyncio.create_task(_acquire(limits, "interrupted"))
    await asyncio.sleep(0)
    await limits.release_queue_slot("q", "other")  # wakes the waiting attempt
    attempt.cancel()
    with pytest.raises(asyncio.CancelledError):
        await attempt
    await asyncio.wait_for(_acquire(limits, "after"), timeout=30)


@pytest.mark.parametrize("limits", ["distributed"], indirect=True)
@pytest.mark.parametrize("broken", [QUEUE, GLOBAL, TASK])
async def test_a_failing_release_does_not_skip_the_others(
    limits: LimitsEnforcer, monkeypatch: pytest.MonkeyPatch, broken: str
) -> None:
    coordination = limits._coordination
    slots = await _acquire(limits, "first")
    original = coordination.lease_set_remove
    removed = []

    async def remove(key: str, member: str) -> bool:
        if key == broken:
            raise ConnectionError("backend down")
        removed.append(key)
        return bool(await original(key, member))

    with monkeypatch.context() as patch:
        patch.setattr(coordination, "lease_set_remove", remove)
        await slots.release()
    assert set(removed) == {QUEUE, GLOBAL, TASK} - {broken}
    # The local guard of the task slot is back even if its lease is not.
    assert limits._local_semaphores["task:limited"]._value == 1
    await original(broken, "first")
    await slots.release()  # a second release gives back nothing more
    await _assert_all_free(limits)


async def test_refused_rate_limit_waits_do_not_use_up_the_queue() -> None:
    scheduler = Scheduler(
        config=fast_config(
            builtin_worker=False,
            queue_limits={"default": 2},
            global_concurrency=2,
            rate_wait_timeout=0.05,
        )
    )

    @scheduler.task(name="limited", rate_limit=RateLimitSpec(limit=1, window=3600.0))
    async def limited() -> None: ...

    @scheduler.task(name="plain")
    async def plain() -> str:
        return "ran"

    async with Sandbox(scheduler=scheduler):
        handles = [await scheduler.enqueue("limited") for _ in range(4)]
        for handle in handles:
            await handle.wait(timeout=30)
        statuses = [(await scheduler.persistence.get_invocation(h.id)).status for h in handles]
        assert statuses.count(TaskState.FAILED) == 3
        assert await (await scheduler.enqueue("plain")).result(timeout=30) == "ran"


async def test_stopping_a_worker_frees_the_slots_of_waiting_tasks() -> None:
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False, queue_limits={"default": 2}, global_concurrency=1)
    )
    running, finish = asyncio.Event(), asyncio.Event()

    @scheduler.task(name="blocker")
    async def blocker() -> str:
        running.set()
        await finish.wait()
        return "done"

    async with Sandbox(scheduler=scheduler) as sandbox:
        handles = [await scheduler.enqueue("blocker") for _ in range(3)]
        await running.wait()
        while sandbox.worker.active_count < 3:
            await asyncio.sleep(0.01)
        await sandbox.worker.stop(grace=0)
        for probe in ("a", "b"):  # both queue slots are free again
            await asyncio.wait_for(
                scheduler.limits.acquire_queue_slot("default", probe), timeout=30
            )
        for probe in ("a", "b"):
            await scheduler.limits.release_queue_slot("default", probe)
        finish.set()
        await sandbox.worker.start()
        assert [await h.result(timeout=30) for h in handles] == ["done"] * 3
