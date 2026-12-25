"""Integration: workflow saga, node retry, map fan-out, versioning, graph
visualization (PRD 6 / WF-001..009)."""

from __future__ import annotations

import asyncio

import pytest

from taskflow import Step, Workflow
from taskflow.exceptions import ConfigurationError, TaskNotFoundError


@pytest.mark.integration
async def test_saga_compensation_runs_in_reverse_order(memory_sandbox) -> None:
    """WF-007: compensations persist, run in reverse, and the workflow settles failed."""
    scheduler = memory_sandbox.scheduler
    order: list[str] = []

    @scheduler.task()
    async def reserve_inventory() -> str:
        order.append("reserve")
        return "reserved"

    @scheduler.task()
    async def charge_payment(prev: str) -> str:
        order.append("charge")
        return "charged"

    @scheduler.task()
    async def create_shipment(prev: str) -> str:
        order.append("ship")
        raise RuntimeError("shipment provider down")

    @scheduler.task()
    async def refund_payment() -> str:
        order.append("refund")
        return "refunded"

    @scheduler.task()
    async def release_inventory() -> str:
        order.append("release")
        return "released"

    workflow = Workflow(
        name="order_saga",
        version=1,
        steps=[
            Step(task=reserve_inventory, name="reserve", compensation=release_inventory),
            Step(task=charge_payment, name="charge", compensation=refund_payment),
            Step(task=create_shipment, name="ship"),
        ],
    )
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "failed"
    steps = state["state"]["steps"]
    # Compensations ran in strict reverse completion order: charge then reserve.
    assert order == ["reserve", "charge", "ship", "refund", "release"]
    assert steps["charge"]["compensation"]["status"] == "compensated"
    assert steps["reserve"]["compensation"]["status"] == "compensated"
    assert state["state"]["compensated"] is True
    # Persisted compensation plan is inspectable.
    assert state["state"]["failed_by"] == ["ship"]


@pytest.mark.integration
async def test_saga_compensation_failure_is_recorded(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def do_thing() -> str:
        return "ok"

    @scheduler.task()
    async def later_fails(prev: str) -> str:
        raise RuntimeError("no way")

    @scheduler.task()
    async def broken_undo() -> str:
        raise RuntimeError("undo broken")

    workflow = Workflow(
        steps=[
            Step(task=do_thing, name="good", compensation=broken_undo),
            Step(task=later_fails, name="bad"),
        ],
    )
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "failed"
    assert state["state"]["compensated"] is False  # compensation itself failed
    steps = state["state"]["steps"]
    assert steps["good"]["compensation"]["status"] == "compensation_failed"


@pytest.mark.integration
async def test_retry_workflow_resumes_from_failed_nodes(memory_sandbox) -> None:
    """WF-004: failed nodes retry; succeeded nodes do not re-execute."""
    scheduler = memory_sandbox.scheduler
    runs: dict[str, int] = {"first": 0, "flaky": 0, "final": 0}

    @scheduler.task()
    async def first() -> str:
        runs["first"] += 1
        return "first-ok"

    @scheduler.task()
    async def flaky(prev: str) -> str:
        runs["flaky"] += 1
        if runs["flaky"] == 1:
            raise RuntimeError("transient")
        return "flaky-ok"

    @scheduler.task()
    async def final(prev: str) -> str:
        runs["final"] += 1
        return "final-ok"

    workflow = Workflow(
        steps=[
            Step(task=first, name="first"),
            Step(task=flaky, name="flaky"),
            Step(task=final, name="final"),
        ],
    )
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "failed"

    retried = await scheduler.retry_workflow(handle.id)
    assert retried is True
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "completed"
    # first ran exactly once; flaky and final ran once more each.
    assert runs == {"first": 1, "flaky": 2, "final": 1}


@pytest.mark.integration
async def test_retry_workflow_with_an_unregistered_task_changes_nothing(memory_sandbox) -> None:
    """The refusal comes before the change, so the retry can be repeated."""
    scheduler = memory_sandbox.scheduler

    @scheduler.task(name="ok")
    async def ok() -> str:
        return "ok"

    @scheduler.task(name="broken")
    async def broken(value: str) -> None:
        raise RuntimeError("boom")

    handle = await scheduler.run_workflow(
        Workflow(steps=[Step(task=ok), Step(task=broken, map_over=["a", "b"])])
    )
    assert (await handle.wait(timeout=15, poll=0.05))["status"] == "failed"
    before = await scheduler.persistence.get_workflow_state(handle.id)

    definition = scheduler.registry._tasks.pop("broken")
    with pytest.raises(TaskNotFoundError, match="'broken' is not registered"):
        await scheduler.retry_workflow(handle.id)
    assert await scheduler.persistence.get_workflow_state(handle.id) == before

    scheduler.registry._tasks["broken"] = definition
    assert await scheduler.retry_workflow(handle.id) is True


@pytest.mark.integration
async def test_map_step_fans_out_and_in(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    processed: list[int] = []

    @scheduler.task()
    async def square(x: int) -> int:
        processed.append(x)
        return x * x

    workflow = Workflow(
        steps=[
            Step(task=square, name="squares", map_over=[1, 2, 3, 4]),
        ],
    )
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "completed"
    steps = state["state"]["steps"]
    assert steps["squares"]["status"] == "succeeded"
    fanout = steps["squares"]["fanout"]
    assert len(fanout) == 4
    assert sorted(m["status"] for m in fanout) == ["succeeded"] * 4
    assert sorted(processed) == [1, 2, 3, 4]


@pytest.mark.integration
async def test_workflow_version_recorded_on_execution(memory_sandbox) -> None:
    """WF-008: every execution records the definition version."""
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def trivial() -> str:
        return "ok"

    workflow = Workflow(name="versioned", version=3, steps=[Step(task=trivial)])
    handle = await scheduler.run_workflow(workflow)
    await handle.wait(timeout=10, poll=0.05)
    document = await scheduler.get_workflow(handle.id)
    assert document["definition"]["version"] == 3


@pytest.mark.integration
async def test_workflow_graph_reflects_state(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def alpha() -> str:
        return "a"

    @scheduler.task()
    async def beta(prev: str) -> str:
        return "b"

    workflow = Workflow(
        steps=[
            Step(task=alpha, name="alpha"),
            Step(task=beta, name="beta", depends_on=("alpha",)),
        ],
    )
    handle = await scheduler.run_workflow(workflow)
    await handle.wait(timeout=10, poll=0.05)
    graph = await scheduler.workflow_graph(handle.id)
    assert graph is not None
    assert graph["name"] == "workflow"
    assert graph["status"] == "completed"
    node_names = {node["name"] for node in graph["nodes"]}
    assert node_names == {"alpha", "beta"}
    edges = {(edge["from"], edge["to"]) for edge in graph["edges"]}
    assert edges == {("alpha", "beta")}


@pytest.mark.integration
async def test_runtime_added_step_runs_after_dependencies(memory_sandbox) -> None:
    """WF-009: a step appended at runtime runs after its deps and shows in the graph."""
    scheduler = memory_sandbox.scheduler
    gate = asyncio.Event()
    seen: list[str] = []

    @scheduler.task()
    async def first() -> str:
        await gate.wait()
        return "first-result"

    @scheduler.task()
    async def added(prev: str) -> str:
        seen.append(prev)
        return "added-result"

    workflow = Workflow(steps=[Step(task=first, name="first")])
    handle = await scheduler.run_workflow(workflow)
    assert await handle.add_step(Step(task=added, name="added", depends_on=("first",))) is True
    gate.set()
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "completed"
    # The added step ran after its dependency and received its result.
    assert seen == ["first-result"]
    assert state["state"]["steps"]["added"]["status"] == "succeeded"

    graph = await scheduler.workflow_graph(handle.id)
    assert graph is not None
    assert {node["name"] for node in graph["nodes"]} == {"first", "added"}
    assert {(edge["from"], edge["to"]) for edge in graph["edges"]} == {("first", "added")}


@pytest.mark.integration
async def test_runtime_added_step_duplicate_name_rejected(memory_sandbox) -> None:
    """WF-009: appending a step with an existing name is rejected, document unchanged."""
    scheduler = memory_sandbox.scheduler
    gate = asyncio.Event()

    @scheduler.task()
    async def blocker() -> str:
        await gate.wait()
        return "ok"

    workflow = Workflow(steps=[Step(task=blocker, name="blocker")])
    handle = await scheduler.run_workflow(workflow)
    with pytest.raises(ConfigurationError, match="duplicate step names"):
        await handle.add_step(Step(task=blocker, name="blocker", depends_on=("blocker",)))
    document = await scheduler.get_workflow(handle.id)
    assert [step["name"] for step in document["definition"]["steps"]] == ["blocker"]
    gate.set()
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "completed"


@pytest.mark.integration
async def test_runtime_added_step_cycle_rejected(memory_sandbox) -> None:
    """WF-009: a self-referencing step would create a cycle and is rejected."""
    scheduler = memory_sandbox.scheduler
    gate = asyncio.Event()

    @scheduler.task()
    async def blocker() -> str:
        await gate.wait()
        return "ok"

    workflow = Workflow(steps=[Step(task=blocker, name="blocker")])
    handle = await scheduler.run_workflow(workflow)
    with pytest.raises(ConfigurationError, match="depends on itself"):
        await handle.add_step(Step(task=blocker, name="loop", depends_on=("loop",)))
    with pytest.raises(ConfigurationError, match="unknown step"):
        await handle.add_step(Step(task=blocker, name="orphan", depends_on=("missing",)))
    gate.set()
    await handle.wait(timeout=15, poll=0.05)


@pytest.mark.integration
async def test_runtime_added_step_rejects_terminal_workflow(memory_sandbox) -> None:
    """WF-009: terminal workflows reject new steps instead of resurrecting."""
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def trivial() -> str:
        return "ok"

    workflow = Workflow(steps=[Step(task=trivial, name="only")])
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=15, poll=0.05)
    assert state["status"] == "completed"
    assert await handle.add_step(Step(task=trivial, name="late", depends_on=("only",))) is False
    document = await scheduler.get_workflow(handle.id)
    assert [step["name"] for step in document["definition"]["steps"]] == ["only"]


@pytest.mark.integration
async def test_workflow_cycle_detection_still_enforced() -> None:
    with pytest.raises(Exception, match="cycle"):
        Workflow(
            steps=[
                Step(task=lambda: None, name="a", depends_on=("b",)),
                Step(task=lambda: None, name="b", depends_on=("a",)),
            ],
        )


@pytest.mark.integration
async def test_workflow_step_without_task_rejected() -> None:
    with pytest.raises(Exception, match="no task"):
        Workflow(steps=[Step(name="empty")])
