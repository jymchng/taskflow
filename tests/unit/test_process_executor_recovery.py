"""The process executor survives the death of its child processes."""

from __future__ import annotations

import asyncio
import os
import signal
import time
from pathlib import Path

import pytest
from tests.fixtures.helpers import fast_config
from tests.unit.test_executors import _context, _definition

from taskflow import Scheduler, task
from taskflow.core.states import TaskState
from taskflow.exceptions import ExecutionError
from taskflow.execution.process_executor import ProcessPoolExecutorAdapter
from taskflow.worker.worker import Worker

pytestmark = pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="needs POSIX signals")


# Module level: process tasks are pickled by reference.
def pid() -> int:
    return os.getpid()


def die() -> None:
    os.kill(os.getpid(), signal.SIGKILL)


def wait_for(path: str, result: str) -> str:
    while not Path(path).exists():
        time.sleep(0.01)
    return result


def meet(mine: str, other: str) -> str:
    Path(mine).touch()
    return wait_for(other, "met")


def wait_then_die(path: str) -> None:
    wait_for(path, "")
    die()


def die_while_missing(runs: str, lives_from: int) -> str:
    with open(runs, "a") as log:
        log.write(f"{os.getpid()}\n")
    if len(Path(runs).read_text().splitlines()) < lives_from:
        die()
    return "survived"


@pytest.fixture
async def make_executor():
    created = []

    async def make(concurrency: int) -> ProcessPoolExecutorAdapter:
        executor = ProcessPoolExecutorAdapter(concurrency=concurrency)
        await executor.start()
        created.append(executor)
        return executor

    yield make
    for executor in created:
        await executor.stop(grace=1.0)


def run(executor, fn, *args, timeout=None):
    definition = _definition(fn, execution_mode="process")
    return executor.execute(definition, args, {}, _context(), timeout=timeout)


async def test_next_task_runs_after_a_child_died(make_executor):
    executor = await make_executor(1)
    crashed = await run(executor, die)
    assert crashed.status == "failed"
    assert isinstance(crashed.exception, ExecutionError)
    assert "died" in str(crashed.exception)
    for _ in range(2):
        outcome = await run(executor, pid)
        assert outcome.status == "succeeded"
        assert outcome.result != os.getpid()


async def test_a_dying_child_does_not_disturb_its_neighbour(make_executor, tmp_path):
    executor = await make_executor(2)
    ready, gate = str(tmp_path / "ready"), str(tmp_path / "gate")
    neighbour = asyncio.create_task(run(executor, meet, ready, gate))
    await asyncio.to_thread(wait_for, ready, "")
    crashed = await run(executor, die)
    Path(gate).touch()
    assert crashed.status == "failed"
    outcome = await neighbour
    assert (outcome.status, outcome.result) == ("succeeded", "met")


async def test_idle_child_killed_between_tasks_costs_nothing(make_executor):
    executor = await make_executor(1)
    victim = (await run(executor, pid)).result
    os.kill(victim, signal.SIGKILL)
    pool = executor._slots[0]._pool
    async with asyncio.timeout(30):
        while not pool._broken:  # noticed by a thread of the pool
            await asyncio.sleep(0.01)
    outcome = await run(executor, pid)
    assert outcome.status == "succeeded"
    assert outcome.result != victim


async def test_child_dying_after_its_task_timed_out(make_executor, tmp_path):
    executor = await make_executor(1)
    gate = tmp_path / "gate"
    abandoned = await run(executor, wait_then_die, str(gate), timeout=0.2)
    assert abandoned.status == "timeout"
    # The child is still busy, so the next task waits for it, within its deadline.
    assert (await run(executor, pid, timeout=0.2)).status == "timeout"
    following = asyncio.create_task(run(executor, pid))
    await asyncio.sleep(0.1)
    assert not following.done()
    gate.touch()
    assert (await following).status == "succeeded"


async def test_children_are_reused_and_run_in_parallel(make_executor, tmp_path):
    executor = await make_executor(2)
    a, b = str(tmp_path / "a"), str(tmp_path / "b")
    async with asyncio.timeout(60):
        both = await asyncio.gather(run(executor, meet, a, b), run(executor, meet, b, a))
    assert [outcome.result for outcome in both] == ["met", "met"]
    pids = {(await run(executor, pid)).result for _ in range(4)}
    assert len(pids) == 1


async def test_stop_and_restart(make_executor):
    executor = await make_executor(1)
    first = (await run(executor, pid)).result
    await executor.stop(grace=1.0)
    await executor.start()
    second = await run(executor, pid)
    assert second.status == "succeeded" and second.result != first


@pytest.mark.parametrize(
    ("lives_from", "final"), [(2, TaskState.SUCCEEDED), (99, TaskState.FAILED)]
)
async def test_crashes_follow_the_retry_policy(tmp_path, lives_from, final):
    """One fresh child per attempt: the retry budget bounds the rebuilds."""
    runs = tmp_path / "runs"
    executor = ProcessPoolExecutorAdapter(concurrency=1)
    scheduler = Scheduler(config=fast_config(builtin_worker=False), executor=executor)
    crashing = task(
        name="crash.retry", execution_mode="process", retries=2, retry_initial_delay=0.01
    )(die_while_missing)
    healthy = task(name="crash.healthy", execution_mode="process")(pid)
    scheduler.register(crashing)
    scheduler.register(healthy)
    await scheduler.start()
    worker = Worker(scheduler=scheduler, poll_timeout=0.02)
    await worker.start()
    try:
        handle = await scheduler.enqueue(crashing, str(runs), lives_from)
        async with asyncio.timeout(60):
            while (await scheduler.persistence.get_invocation(handle.id)).status is not final:
                await asyncio.sleep(0.02)
        children = runs.read_text().split()
        assert len(children) == min(lives_from, 3)
        assert len(set(children)) == len(children)
        after = await scheduler.enqueue(healthy)
        assert await after.result(timeout=60) != os.getpid()
        assert runs.read_text().split() == children  # nothing keeps crashing
        dead = await scheduler.list_dead_letters()
        assert dead.total == (1 if final is TaskState.FAILED else 0)
    finally:
        await worker.stop(grace=1.0)
        await scheduler.stop(grace=1.0)


async def test_max_tasks_per_child_replaces_children_under_load():
    executor = ProcessPoolExecutorAdapter(concurrency=1, max_tasks_per_child=2)
    await executor.start()
    try:
        async with asyncio.timeout(120):
            outcomes = await asyncio.gather(*(run(executor, pid) for _ in range(3)))
    finally:
        await executor.stop(grace=1.0)
    pids = [outcome.result for outcome in outcomes]
    assert [pids.count(child) for child in dict.fromkeys(pids)] == [2, 1]
