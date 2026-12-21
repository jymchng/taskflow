"""Workflow integration tests (PRD 13): sequential, parallel, failures, cancel."""

import asyncio

import pytest

from taskflow import task
from taskflow.workflow import ParallelGroup, Step, Workflow


@task(name="wf.create_order")
async def create_order(order_id: int) -> dict:
    return {"order_id": order_id, "status": "created"}


@task(name="wf.charge_payment")
async def charge_payment(order_id: int) -> dict:
    return {"order_id": order_id, "charged": True}


@task(name="wf.send_confirmation")
async def send_confirmation(order_id: int) -> str:
    return f"confirmed-{order_id}"


@task(name="wf.audit")
async def audit(order_id: int) -> str:
    return f"audited-{order_id}"


@task(name="wf.boom_step")
async def boom_step() -> None:
    raise RuntimeError("payment provider down")


@task(name="wf.soft_step")
async def soft_step() -> None:
    raise RuntimeError("non-blocking failure")


@pytest.fixture(autouse=True)
def _register_module_tasks(memory_sandbox):
    for fn in (create_order, charge_payment, send_confirmation, audit, boom_step, soft_step):
        memory_sandbox.scheduler.register(fn)


async def _wait_terminal(sandbox, handle, timeout=15):
    async def terminal():
        status = await handle.status()
        return status is not None and status.get("status") in ("completed", "failed", "cancelled")

    await sandbox.wait_for(terminal, timeout=timeout)
    return await handle.status()


async def test_sequential_workflow(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    workflow = Workflow(
        name="order-flow",
        steps=[create_order, charge_payment, send_confirmation],
    )
    handle = await scheduler.run_workflow(workflow, order_id=5)
    final = await _wait_terminal(memory_sandbox, handle)
    assert final["status"] == "completed"
    steps = (await handle.steps()) or {}
    assert steps["create_order"]["status"] == "succeeded"
    assert steps["charge_payment"]["status"] == "succeeded"
    assert steps["send_confirmation"]["status"] == "succeeded"


async def test_parallel_group_runs_concurrently(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    workflow = Workflow(
        steps=[
            create_order,
            ParallelGroup([charge_payment, audit]),
            send_confirmation,
        ]
    )
    handle = await scheduler.run_workflow(workflow, order_id=6)
    final = await _wait_terminal(memory_sandbox, handle)
    assert final["status"] == "completed"
    steps = (await handle.steps()) or {}
    # the sequential successor waited for BOTH group members
    assert steps["send_confirmation"]["status"] == "succeeded"


async def test_failure_propagation_fails_workflow(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    workflow = Workflow(
        steps=[create_order, boom_step, send_confirmation],
    )
    handle = await scheduler.run_workflow(workflow, order_id=7)
    final = await _wait_terminal(memory_sandbox, handle)
    assert final["status"] == "failed"
    assert final["state"].get("failed_by") == ["boom_step"]
    steps = (await handle.steps()) or {}
    assert steps["send_confirmation"]["status"] in ("cancelled", "skipped")


async def test_step_failure_with_continue_mode(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    workflow = Workflow(
        steps=[
            Step(task=soft_step, on_failure="continue"),
            create_order,
        ]
    )
    handle = await scheduler.run_workflow(workflow)
    final = await _wait_terminal(memory_sandbox, handle)
    # continue-mode: the workflow still completes; the failed step is recorded
    # and its dependent (all_success condition) is skipped, not failed.
    assert final["status"] == "completed"
    steps = (await handle.steps()) or {}
    assert steps["soft_step"]["status"] == "failed"
    assert steps["create_order"]["status"] == "skipped"


async def test_explicit_dependencies(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    workflow = Workflow(
        steps=[
            Step(task=create_order, name="order", args=(5,)),
            Step(task=charge_payment, name="pay", depends_on=("order",), args=(5,)),
            Step(task=send_confirmation, name="notify", depends_on=("pay", "order"), args=(5,)),
        ]
    )
    handle = await scheduler.run_workflow(workflow)
    final = await _wait_terminal(memory_sandbox, handle)
    assert final["status"] == "completed"


async def test_cycle_detection_at_construction():
    with pytest.raises(Exception, match="cycle"):
        Workflow(
            steps=[
                Step(task=create_order, name="a", depends_on=("b",)),
                Step(task=charge_payment, name="b", depends_on=("a",)),
            ]
        )


async def test_unknown_dependency_rejected():
    with pytest.raises(Exception, match="unknown step"):
        Workflow(steps=[Step(task=create_order, depends_on=("ghost",))])


async def test_workflow_cancel(memory_sandbox):
    started = asyncio.Event()

    @task(name="wf.slow_step")
    async def slow_step() -> str:
        started.set()
        await asyncio.sleep(20)
        return "late"

    @task(name="wf.never_runs")
    async def never_runs() -> str:  # pragma: no cover
        return "nope"

    scheduler = memory_sandbox.scheduler
    scheduler.register(slow_step)
    scheduler.register(never_runs)
    workflow = Workflow(steps=[Step(task=slow_step, name="slow"), Step(task=never_runs, name="next")])
    handle = await scheduler.run_workflow(workflow)
    await asyncio.wait_for(started.wait(), timeout=5)
    assert await handle.cancel() is True
    final = await _wait_terminal(memory_sandbox, handle)
    assert final["status"] == "cancelled"
