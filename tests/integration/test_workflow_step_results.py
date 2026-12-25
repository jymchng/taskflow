"""Map and wait steps: settling, suspension and results passed downstream."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, Step, Workflow
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.workflow import ParallelGroup

pytestmark = pytest.mark.integration


@pytest.fixture(params=["memory", "sqlite"])
async def scheduler(request: pytest.FixtureRequest, tmp_path: Any) -> AsyncIterator[Scheduler]:
    config = fast_config(builtin_worker=False)
    if request.param == "memory":
        built = Scheduler(config=config)
    else:
        path = tmp_path / "workflow.sqlite3"
        built = Scheduler(
            config=config,
            queue=SQLiteQueue(path),
            persistence=SQLitePersistence(path),
            results=SQLiteResultStore(path),
            coordination=SQLiteCoordination(path),
        )
    async with Sandbox(scheduler=built) as sandbox:
        yield sandbox.scheduler


@pytest.fixture
def received(scheduler: Scheduler) -> dict[str, tuple[Any, ...]]:
    """Positional arguments each recording task was called with."""
    return {}


@pytest.fixture
def record(scheduler: Scheduler, received: dict[str, tuple[Any, ...]]) -> Callable[..., str]:
    """Register a task that records its arguments and returns ``fn(*args)``."""

    def _record(name: str, fn: Callable[..., Any] = lambda *args: None) -> str:
        async def body(*args: Any) -> Any:
            received[name] = args
            return fn(*args)

        scheduler.register(body, name=name)
        return name

    return _record


async def _run(scheduler: Scheduler, *steps: Any) -> tuple[Any, dict[str, Any]]:
    handle = await scheduler.run_workflow(Workflow(steps=list(steps)))
    return handle, await handle.wait(timeout=5, poll=0.02)


# -- map ---------------------------------------------------------------------
async def test_map_passes_ordered_results_downstream(scheduler, record, received) -> None:
    async def slow_first(x: int) -> int:
        await asyncio.sleep(0.1 if x == 1 else 0)
        return x * 2

    scheduler.register(slow_first, name="double")
    _, state = await _run(
        scheduler, Step(task="double", map_over=[1, 2, 3]), Step(task=record("total"))
    )
    assert state["status"] == "completed"
    assert received["total"] == ([2, 4, 6],)


@pytest.mark.parametrize("entry", [True, False])
async def test_empty_map_succeeds_with_an_empty_list(scheduler, record, received, entry) -> None:
    before = [] if entry else [Step(task=record("before"))]
    _, state = await _run(
        scheduler, *before, Step(task=record("m"), map_over=[]), Step(task=record("after"))
    )
    assert state["status"] == "completed"
    assert "m" not in received
    assert received["after"] == ([],)


async def test_workflow_of_only_empty_maps_completes(scheduler, record) -> None:
    # "late" is declared before the step it depends on.
    task = record("m")
    _, state = await _run(
        scheduler,
        ParallelGroup(
            [
                Step(task=task, name="late", map_over=[], depends_on=("early",)),
                Step(task=task, name="early", map_over=[]),
            ]
        ),
    )
    assert state["status"] == "completed"


# -- wait_for_event ----------------------------------------------------------
@pytest.mark.parametrize("with_task", [True, False])
async def test_entry_wait_step_suspends_until_its_event(
    scheduler, record, received, with_task
) -> None:
    task = record("approve") if with_task else None
    handle, state = await _run(
        scheduler, Step(task=task, name="gate", wait_for_event="ok"), Step(task=record("next"))
    )
    assert state["status"] == "suspended"
    await scheduler.emit_event("other")
    await asyncio.sleep(0.1)
    assert received == {}

    await scheduler.emit_event("ok", {"by": "bob"})
    state = await handle.wait(timeout=5, poll=0.02)
    assert state["status"] == "completed"
    if with_task:  # the task gets the payload, the next step its result (None)
        assert received == {"approve": ({"by": "bob"},), "next": ()}
    else:
        assert received == {"next": ({"by": "bob"},)}


async def test_event_payload_reaches_the_next_step(scheduler, record, received) -> None:
    handle, state = await _run(
        scheduler,
        Step(task=record("first")),
        Step(name="gate", wait_for_event="ok"),
        Step(task=record("next")),
    )
    assert state["status"] == "suspended"
    await scheduler.emit_event("ok", {"by": "bob"})
    assert (await handle.wait(timeout=5, poll=0.02))["status"] == "completed"
    assert received["next"] == ({"by": "bob"},)


async def test_manual_resume_passes_nothing(scheduler, record, received) -> None:
    handle, _ = await _run(
        scheduler, Step(name="gate", wait_for_event="ok"), Step(task=record("next"))
    )
    assert await scheduler.resume_workflow(handle.id) is True
    assert (await handle.wait(timeout=5, poll=0.02))["status"] == "completed"
    assert received["next"] == ()


# -- joins -------------------------------------------------------------------
async def test_join_lists_every_parent_result_in_order(scheduler, record, received) -> None:
    handle, state = await _run(
        scheduler,
        ParallelGroup(
            [
                Step(task=record("inc", lambda x: x + 1), name="m", map_over=[1, 2]),
                Step(name="gate", wait_for_event="ok"),
                Step(task=record("none"), name="empty", map_over=[]),
                Step(task=record("plain", lambda: "p"), name="plain"),
            ]
        ),
        Step(task=record("join")),
    )
    assert state["status"] == "suspended"
    await scheduler.emit_event("ok", {"by": "bob"})
    assert (await handle.wait(timeout=5, poll=0.02))["status"] == "completed"
    assert received["join"] == ([[2, 3], {"by": "bob"}, [], "p"],)
