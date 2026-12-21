"""Workflow definition and the caller-side handle.

A workflow is a normalized list of steps:

* plain sequential lists chain implicitly (step N depends on step N-1);
* :class:`ParallelGroup` runs its members concurrently after the previous
  step; the next step waits for the whole group;
* explicit ``depends_on`` references allow arbitrary DAGs (validated for
  cycles at construction).

Execution model (honest scope, PRD 13.5): coordination state is persisted per
backend, but continuation depends on a running scheduler; delivery is
at-least-once. Durable execution (Temporal-style guarantees) is **planned**,
not provided — documented as such everywhere.
"""

from __future__ import annotations

import contextlib  # noqa: F401  (reserved for future runtime helpers)
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from taskflow.core.task import TaskDefinition
from taskflow.exceptions import TaskflowError
from taskflow.workflow.graph import validate_dependency_graph

if TYPE_CHECKING:
    from taskflow.scheduler.scheduler import Scheduler

__all__ = ["ParallelGroup", "Step", "Workflow", "WorkflowHandle"]


@dataclass(slots=True)
class Step:
    """One task within a workflow.

    Advanced forms (PRD 6):

    * ``compensation`` — saga compensation task, run (in reverse order) for
      completed steps when the workflow fails (PRD 6.5).
    * ``wait_for_event`` — suspension point: the workflow persists its state
      and stops occupying a worker until the named application event arrives
      (PRD 6.6). ``wait_timeout`` bounds the wait.
    * ``map_over`` — fan-out: the task runs once per item; the step succeeds
      when every member succeeds and passes the ordered result list downstream
      (PRD 6.2 Map).
    """

    task: str | TaskDefinition | Callable[..., Any] | None = None
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    name: str | None = None
    depends_on: tuple[str, ...] = ()
    on_failure: str = "fail_workflow"  # or "continue"
    condition: str = "all_success"  # or "any_success"
    queue: str | None = None
    timeout: float | None = None
    # Saga compensation (PRD 6.5).
    compensation: str | TaskDefinition | Callable[..., Any] | None = None
    compensation_kwargs: dict[str, Any] = field(default_factory=dict)
    # Suspension point (PRD 6.6).
    wait_for_event: str | None = None
    wait_timeout: float | None = None
    # Fan-out over a collection (PRD 6.2 Map).
    map_over: Sequence[Any] | None = None

    def resolve_task_name(self) -> str:
        target = self.task
        if isinstance(target, TaskDefinition):
            return target.name
        definition = getattr(target, "__taskflow_definition__", None)
        if definition is not None:
            return definition.name
        if isinstance(target, str):
            return target
        if target is None:
            return ""  # wait steps carry no task
        module = getattr(target, "__module__", "app")
        qualname = getattr(target, "__qualname__", getattr(target, "__name__", repr(target)))
        return f"{module}.{qualname}"

    def definition(self) -> TaskDefinition | None:
        target = self.task
        if isinstance(target, TaskDefinition):
            return target
        return getattr(target, "__taskflow_definition__", None)


@dataclass(slots=True)
class ParallelGroup:
    """Steps executed concurrently (same upstream dependency, no inter-deps)."""

    steps: Sequence[Step]


class Workflow:
    """Definition of a workflow; start it with ``scheduler.run_workflow``.

    ``version`` is recorded on every execution so running workflows are not
    silently reinterpreted when a new definition version deploys (PRD 6.7 / WF-008).
    """

    def __init__(
        self,
        *,
        steps: Sequence[Step | ParallelGroup | Callable[..., Any]],
        name: str | None = None,
        description: str | None = None,
        version: int = 1,
    ) -> None:
        self.name = name or "workflow"
        self.description = description
        self.version = version
        self._steps = self._normalize(steps)
        self._validate()

    # ------------------------------------------------------------------ #
    @property
    def steps(self) -> list[dict[str, Any]]:
        """Normalized step specs (serializable, used by the runtime)."""
        return [dict(step) for step in self._steps]

    def _normalize(self, raw: Sequence[Step | ParallelGroup | Callable[..., Any]]) -> list[dict[str, Any]]:
        # Expand into an ordered list of (step_spec, is_group_member).
        expanded: list[tuple[Step, bool]] = []
        for entry in raw:
            if isinstance(entry, ParallelGroup):
                for step in entry.steps:
                    expanded.append((step if isinstance(step, Step) else Step(task=step), True))
            elif isinstance(entry, Step):
                expanded.append((entry, False))
            elif callable(entry):
                expanded.append((Step(task=entry), False))
            else:
                raise TaskflowError(f"unsupported workflow entry: {entry!r}")

        normalized: list[dict[str, Any]] = []
        auto_names: dict[str, int] = {}
        previous_chain: list[str] = []  # steps that the next sequential step depends on
        index = 0
        while index < len(expanded):
            step, in_group = expanded[index]
            name = step.name or _auto_name(step, auto_names)
            if step.task is None and not step.wait_for_event:
                raise TaskflowError(
                    f"workflow step {name!r} has no task; a step must either run a task "
                    "or wait for an event (wait_for_event=...)"
                )
            # Steps with no declared dependencies chain onto the previous
            # sequential step / group (PRD 13.1), group members included.
            depends = tuple(step.depends_on) or tuple(previous_chain)
            normalized.append(
                {
                    "name": name,
                    "task": step.resolve_task_name(),
                    "args": list(step.args),
                    "kwargs": dict(step.kwargs),
                    "depends_on": list(depends),
                    "on_failure": step.on_failure,
                    "condition": step.condition,
                    "queue": step.queue,
                    "timeout": step.timeout,
                    "compensation": _resolve_compensation_name(step.compensation),
                    "compensation_kwargs": dict(step.compensation_kwargs),
                    "wait_for_event": step.wait_for_event,
                    "wait_timeout": step.wait_timeout,
                    "map_over": list(step.map_over) if step.map_over is not None else None,
                }
            )
            if in_group:
                # Group members share deps with each other; the next
                # sequential step waits for ALL of them.
                group_names = [name]
                while index + 1 < len(expanded) and expanded[index + 1][1]:
                    index += 1
                    member, _ = expanded[index]
                    member_name = member.name or _auto_name(member, auto_names)
                    if member.task is None and not member.wait_for_event:
                        raise TaskflowError(
                            f"workflow step {member_name!r} has no task; a step must either run a task "
                            "or wait for an event (wait_for_event=...)"
                        )
                    member_depends = tuple(member.depends_on) or tuple(previous_chain)
                    normalized.append(
                        {
                            "name": member_name,
                            "task": member.resolve_task_name(),
                            "args": list(member.args),
                            "kwargs": dict(member.kwargs),
                            "depends_on": list(member_depends),
                            "on_failure": member.on_failure,
                            "condition": member.condition,
                            "queue": member.queue,
                            "timeout": member.timeout,
                            "compensation": _resolve_compensation_name(member.compensation),
                            "compensation_kwargs": dict(member.compensation_kwargs),
                            "wait_for_event": member.wait_for_event,
                            "wait_timeout": member.wait_timeout,
                            "map_over": list(member.map_over) if member.map_over is not None else None,
                        }
                    )
                    group_names.append(member_name)
                previous_chain = group_names
            else:
                previous_chain = [name]
            index += 1
        return normalized

    def _validate(self) -> None:
        graph_steps = [
            {"name": step["name"], "depends_on": step["depends_on"]} for step in self._steps
        ]
        validate_dependency_graph(graph_steps)

    def __repr__(self) -> str:
        return f"Workflow(name={self.name!r}, steps={len(self._steps)})"


class WorkflowHandle:
    """Handle to a running workflow execution."""

    def __init__(self, scheduler: Scheduler, workflow_id: str) -> None:
        self._scheduler = scheduler
        self.id = workflow_id

    async def status(self) -> dict[str, Any] | None:
        return await self._scheduler.persistence.get_workflow_state(self.id)

    async def wait(self, *, timeout: float | None = None, poll: float = 0.1) -> dict[str, Any]:
        """Poll until the workflow reaches a terminal (or suspended) state."""
        import asyncio
        import time

        deadline = time.monotonic() + timeout if timeout is not None else None
        while True:
            state = await self.status()
            if state is None:
                raise TaskflowError(f"workflow {self.id} does not exist")
            if state.get("status") in ("completed", "failed", "cancelled", "compensated", "suspended"):
                return state
            if deadline is not None and time.monotonic() > deadline:
                raise TimeoutError(f"workflow {self.id} did not finish within the timeout")
            await asyncio.sleep(poll)

    async def cancel(self) -> bool:
        return await self._scheduler.cancel_workflow(self.id)

    async def retry(self) -> bool:
        """Retry failed nodes without re-executing successful ones (WF-004)."""
        return await self._scheduler.retry_workflow(self.id)

    async def steps(self) -> dict[str, Any] | None:
        state = await self.status()
        return None if state is None else state.get("state", {}).get("steps")


def _auto_name(step: Step, counters: dict[str, int]) -> str:
    base = (step.resolve_task_name() or (step.wait_for_event or "wait")).rsplit(".", 1)[-1]
    counters[base] = counters.get(base, 0) + 1
    occurrence = counters[base]
    return base if occurrence == 1 else f"{base}_{occurrence}"


def _resolve_compensation_name(compensation: Any) -> str | None:
    if compensation is None:
        return None
    if isinstance(compensation, TaskDefinition):
        return compensation.name
    definition = getattr(compensation, "__taskflow_definition__", None)
    if definition is not None:
        return definition.name
    if isinstance(compensation, str):
        return compensation
    module = getattr(compensation, "__module__", "app")
    qualname = getattr(compensation, "__qualname__", getattr(compensation, "__name__", repr(compensation)))
    return f"{module}.{qualname}"
