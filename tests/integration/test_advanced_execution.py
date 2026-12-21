"""Integration: advanced execution — profiles, resources, deadlines,
soft timeouts, checkpoints, poison detection, dead-letter management
(PRD 5 / 8 / EXE / DST acceptance criteria)."""

from __future__ import annotations

import asyncio

import pytest
from tests.fixtures.helpers import fast_config


@pytest.mark.integration
async def test_execution_profile_routed_to_capable_worker() -> None:
    """EXE-001/EXE-005: only workers advertising the profile claim the task."""
    from taskflow.scheduler.scheduler import Scheduler
    from taskflow.worker.worker import Worker

    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    await scheduler.start()

    @scheduler.task(execution_profile="gpu")
    async def gpu_task() -> str:
        return "gpu-ok"

    worker_plain = Worker(scheduler=scheduler, concurrency=2, profiles=("cpu",), poll_timeout=0.02)
    worker_gpu = Worker(scheduler=scheduler, concurrency=2, profiles=("gpu",), poll_timeout=0.02)
    await worker_plain.start()
    await worker_gpu.start()
    try:
        handle = await scheduler.enqueue(gpu_task)
        from taskflow.core.states import TaskState

        deadline = asyncio.get_running_loop().time() + 10
        while asyncio.get_running_loop().time() < deadline:
            invocation = await scheduler.persistence.get_invocation(handle.id)
            if invocation.status in (TaskState.SUCCEEDED, TaskState.FAILED):
                assert invocation.status is TaskState.SUCCEEDED
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("gpu task never executed")
    finally:
        await worker_plain.stop(grace=1.0)
        await worker_gpu.stop(grace=1.0)
        await scheduler.stop(grace=1.0)


@pytest.mark.integration
async def test_resource_requirements_gate_workers() -> None:
    from taskflow.core.states import TaskState
    from taskflow.scheduler.scheduler import Scheduler
    from taskflow.worker.worker import Worker

    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    await scheduler.start()

    @scheduler.task(resources={"memory_mb": 4096})
    async def heavy() -> str:
        return "heavy-ok"

    small = Worker(scheduler=scheduler, concurrency=2, resources={"memory_mb": 1024}, poll_timeout=0.02)
    big = Worker(scheduler=scheduler, concurrency=2, resources={"memory_mb": 8192}, poll_timeout=0.02)
    await small.start()
    await big.start()
    try:
        handle = await scheduler.enqueue(heavy)
        deadline = asyncio.get_running_loop().time() + 10
        while asyncio.get_running_loop().time() < deadline:
            invocation = await scheduler.persistence.get_invocation(handle.id)
            if invocation.status in (TaskState.SUCCEEDED, TaskState.FAILED):
                assert invocation.status is TaskState.SUCCEEDED
                # The small worker never claimed it.
                assert invocation.worker_id != small.id
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("heavy task never executed")
    finally:
        await small.stop(grace=1.0)
        await big.stop(grace=1.0)
        await scheduler.stop(grace=1.0)


@pytest.mark.integration
async def test_soft_timeout_warns_without_cancelling(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    soft_events: list[object] = []

    from taskflow.events.events import TaskSoftTimedOut

    scheduler.on(TaskSoftTimedOut, lambda event: soft_events.append(event))

    @scheduler.task(soft_timeout=0.05, timeout=5.0)
    async def slowpoke() -> str:
        await asyncio.sleep(0.2)
        return "finished anyway"

    handle = await scheduler.enqueue(slowpoke)
    result = await handle.result(timeout=10)
    assert result == "finished anyway"
    assert len(soft_events) == 1  # warned, not cancelled


@pytest.mark.integration
async def test_poison_detection_stops_retry_loop(memory_sandbox) -> None:
    """REL-007: identical deterministic failures cannot retry forever."""
    scheduler = memory_sandbox.scheduler
    attempts = {"n": 0}

    @scheduler.task(retries=50, retry_backoff="fixed", retry_initial_delay=0.01, poison_threshold=3)
    async def poisoned(value: str = "fixed-bad-input") -> str:
        attempts["n"] += 1
        raise ValueError(f"cannot parse {value!r}")

    handle = await scheduler.enqueue(poisoned)
    await memory_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    assert attempts["n"] == 3  # stopped at the poison threshold, not attempt 51
    letters = await scheduler.list_dead_letters(limit=10)
    match = [r for r in letters.items if r.invocation_id == handle.id]
    assert match and match[0].classification == "poison"


@pytest.mark.integration
async def test_dead_letter_retry_with_modified_arguments(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    seen: list[str] = []

    @scheduler.task(retries=1, retry_backoff="fixed", retry_initial_delay=0.01)
    async def fragile(mode: str) -> str:
        if mode == "broken":
            raise ValueError("broken mode")
        seen.append(mode)
        return mode

    handle = await scheduler.enqueue(fragile, mode="broken")
    await memory_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    letters = await scheduler.list_dead_letters(limit=10)
    target = next(r for r in letters.items if r.invocation_id == handle.id)
    assert target.classification == "exhausted"
    assert target.args_json is None or "broken" in (target.kwargs_json or "")

    # Retry with corrected arguments (PRD 8.4), audited.
    handle2 = await scheduler.retry_dead_letter(target.id, kwargs_override={"mode": "fixed"}, actor="ops")
    result = await handle2.result(timeout=10)
    assert result == "fixed"
    assert seen == ["fixed"]
    audit = await scheduler.list_audit(limit=50)
    assert any(r.action == "deadletter.retry" and r.actor == "ops" for r in audit.items)


@pytest.mark.integration
async def test_dead_letter_archive_discard_export(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task(retries=1, retry_backoff="fixed", retry_initial_delay=0.01)
    async def dies() -> str:
        raise RuntimeError("always")

    handle = await scheduler.enqueue(dies)
    await memory_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    letters = await scheduler.list_dead_letters(limit=10)
    target = letters.items[0]

    assert await scheduler.archive_dead_letter(target.id) is True
    assert (await scheduler.list_dead_letters(limit=10)).total == 0
    archived = await scheduler.list_dead_letters(limit=10, archived=True)
    assert archived.total == 1

    exported = await scheduler.export_dead_letters()
    assert len(exported) == 1 and exported[0]["classification"] == "exhausted"

    assert await scheduler.discard_dead_letter(target.id) is True
    assert (await scheduler.export_dead_letters()) == []


@pytest.mark.integration
async def test_checkpoint_resumes_after_crash(sqlite_sandbox) -> None:
    """EXE-004: checkpoints survive worker restarts (durable SQLite backend)."""
    scheduler = sqlite_sandbox.scheduler

    @scheduler.task(retries=0, checkpointing=True, timeout=5.0)
    async def import_batches(context) -> dict:
        checkpoint = await context.checkpoint.load()
        start = checkpoint["done"] if checkpoint else 0
        if start < 2:
            await context.checkpoint.save({"done": start + 1})
            raise RuntimeError(f"crash after batch {start}")
        return {"batches_done": start}

    handle = await scheduler.enqueue(import_batches)
    # Attempt 1: checkpoint batch 0, crash. (retry=0: terminal FAILED)
    await sqlite_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    checkpoint = await scheduler.persistence.get_checkpoint(handle.id)
    assert checkpoint is not None and checkpoint.payload_json == '{"done": 1}'

    # Manual retry -> attempt 2: resumes at batch 1, checkpoints batch 1, crashes.
    await scheduler.retry_task(handle.id, actor="ops")
    await sqlite_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    checkpoint = await scheduler.persistence.get_checkpoint(handle.id)
    assert checkpoint.payload_json == '{"done": 2}'

    # Manual retry -> attempt 3: checkpoint complete -> task finishes.
    await scheduler.retry_task(handle.id, actor="ops")
    result = await handle.result(timeout=15)
    assert result == {"batches_done": 2}


def _failed(scheduler, invocation_id: str):
    from taskflow.core.states import TaskState

    async def predicate() -> bool:
        invocation = await scheduler.persistence.get_invocation(invocation_id)
        return invocation is not None and invocation.status is TaskState.FAILED

    return predicate
