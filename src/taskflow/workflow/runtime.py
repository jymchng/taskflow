"""Workflow runtime: state machine driving workflow execution.

State is persisted as a JSON document per workflow. Continuation happens
whenever a member task completes (the worker calls
``Scheduler._advance_workflow``). Semantics are honest (PRD 13.5):

* dependencies gate on persisted step statuses;
* failure with ``on_failure="fail_workflow"`` fails the workflow; steps with
  a declared ``compensation`` run in reverse completion order (saga, PRD 6.5)
  and their outcomes are persisted before the workflow settles as
  ``failed`` (all compensations ran) or stays ``compensating`` while they
  are in flight;
* ``wait_for_event`` steps suspend the workflow — no worker is occupied —
  until the matching application event is emitted; ``wait_timeout`` bounds
  the wait (PRD 6.6);
* ``map_over`` steps fan out into per-item invocations and fan in an ordered
  result list (PRD 6.2 Map);
* ``retry_workflow`` resets failed nodes without re-executing succeeded ones
  (WF-004);
* steps can be appended while the workflow runs (WF-009): the addition is
  DAG-validated against the existing definition, persisted, then scheduled by
  the normal advance path;
* the definition version is recorded on every execution (WF-008);
* delivery of member tasks is at-least-once; workflow coordination itself is
  *not* a durable-execution engine — a scheduler crash mid-advance is
  recovered by the next completion event or manual re-advance.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from taskflow._utils import new_id
from taskflow.core.states import TaskState
from taskflow.events.events import (
    WorkflowStepCancelled,
    WorkflowStepFailed,
    WorkflowStepSkipped,
    WorkflowStepStarted,
    WorkflowStepSucceeded,
)
from taskflow.exceptions import PayloadTooLargeError
from taskflow.workflow.graph import validate_dependency_graph
from taskflow.workflow.workflow import (
    Step,
    Workflow,
    WorkflowHandle,
    normalize_step,
    unique_step_name,
)

logger = logging.getLogger("taskflow.workflow")

#: Private ``Scheduler.enqueue`` option: this work was accepted earlier (a
#: compensation, a node retry), so a payload limit lowered since must not
#: refuse it.
ACCEPTED_WORK = "_accepted_work"

_TERMINAL_STEP_STATUSES = frozenset({"succeeded", "failed", "cancelled", "skipped"})
# A workflow accepts new steps only while it can still make progress; terminal
# and compensating executions are rejected (WF-009).
_STEP_ADDABLE_STATUSES = frozenset({"running", "suspended"})


class WorkflowRuntime:
    """Creates and advances workflow executions."""

    def __init__(self, scheduler: Any) -> None:
        self._scheduler = scheduler

    # ------------------------------------------------------------------ #
    async def start(self, workflow: Workflow, **inputs: Any) -> WorkflowHandle:
        workflow_id = new_id("wf")
        steps = workflow.steps
        for step in steps:
            self._check_step_payload(step, list(inputs.values()))
        document: dict[str, Any] = {
            "id": workflow_id,  # carried in-document so any backend can resume
            "definition": {
                "name": workflow.name,
                # Version recorded on every execution (WF-008): running
                # workflows never silently adopt new definition semantics.
                "version": workflow.version,
                "description": workflow.description,
                "steps": steps,
                # Entry steps (no depends_on) without explicit args receive
                # these workflow inputs as their positional arguments.
                "inputs": list(inputs.values()),
            },
            "state": {
                "steps": {
                    step["name"]: self._initial_step_state(step) for step in steps
                }
            },
            "status": "running",
        }
        await self._scheduler.persistence.save_workflow_state(workflow_id, document)
        await self.advance(workflow_id)
        return WorkflowHandle(self._scheduler, workflow_id)

    async def add_step(self, workflow_id: str, step: Step) -> bool:
        """Append a step to a workflow that is still running (WF-009).

        The step is persisted in ``definition.steps``, initialized in
        ``state.steps`` and then the existing advance machinery schedules it.
        A step without ``depends_on`` appends after the current last step (it
        becomes an entry step for an empty definition).

        Returns ``False`` when the workflow does not exist or is no longer
        running/suspended. Invalid additions raise ``ConfigurationError``
        from :func:`validate_dependency_graph` (duplicate name, unknown
        dependency, cycle) and leave the document untouched.
        """
        document = await self._scheduler.persistence.get_workflow_state(workflow_id)
        if document is None or document.get("status") not in _STEP_ADDABLE_STATUSES:
            return False
        steps: list[dict[str, Any]] = document["definition"]["steps"]
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
        name = unique_step_name(step, list(step_state))
        depends_on = tuple(step.depends_on) or ((steps[-1]["name"],) if steps else ())
        spec = normalize_step(step, name=name, depends_on=depends_on)
        # Definition-time validation is reused verbatim, against the whole
        # (existing + new) graph.
        validate_dependency_graph(
            [
                {"name": entry["name"], "depends_on": entry.get("depends_on", ())}
                for entry in [*steps, spec]
            ]
        )
        self._check_step_payload(spec, document["definition"].get("inputs") or [])
        steps.append(spec)
        step_state[name] = self._initial_step_state(spec)
        await self._scheduler.persistence.save_workflow_state(workflow_id, document)
        await self.advance(workflow_id)
        return True

    def _check_step_payload(self, step: dict[str, Any], inputs: list[Any]) -> None:
        """Refuse a definition with arguments over the payload limit up front.

        Arguments received from a previous step are only known, and checked,
        when the step is enqueued.
        """
        check = self._scheduler._check_payload
        if step.get("compensation"):
            check(step["compensation"], (), step.get("compensation_kwargs") or {})
        if not step.get("task"):
            return
        args = step.get("args") or ()
        kwargs = step.get("kwargs") or {}
        if step.get("map_over") is not None and not args:
            for item in step["map_over"]:
                check(step["task"], (item,), kwargs)
            return
        if not args and not step.get("depends_on"):
            args = inputs
        check(step["task"], args, kwargs)

    def _initial_step_state(self, step: dict[str, Any]) -> dict[str, Any]:
        info: dict[str, Any] = {
            "status": "pending",
            "invocation_id": None,
            "error": None,
        }
        if step.get("map_over") is not None:
            info["fanout"] = [
                {"name": f"{step['name']}#{i}", "invocation_id": None, "status": "pending", "item": item}
                for i, item in enumerate(step["map_over"])
            ]
        if step.get("compensation"):
            info["compensation"] = {"task": step["compensation"], "invocation_id": None, "status": None}
        return info

    # ------------------------------------------------------------------ #
    async def advance(self, workflow_id: str) -> None:
        document = await self._scheduler.persistence.get_workflow_state(workflow_id)
        if document is None:
            logger.warning("workflow %s has no persisted state", workflow_id)
            return
        status = document.get("status")
        if status not in ("running", "compensating"):
            return
        steps = document["definition"]["steps"]
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]

        await self._sync_invocation_statuses(workflow_id, steps, step_state)
        if document.get("status") == "compensating":
            await self._settle_compensations(workflow_id, document, steps, step_state)
            return

        await self._apply_failures(document, steps, step_state)
        if document["status"] == "compensating":
            await self._scheduler.persistence.save_workflow_state(workflow_id, document)
            return
        self._settle_empty_maps(workflow_id, steps, step_state)
        await self._skip_unsatisfiable_steps(workflow_id, steps, step_state)
        await self._suspend_on_wait_steps(document, steps, step_state)
        if document["status"] == "suspended":
            await self._scheduler.persistence.save_workflow_state(workflow_id, document)
            return
        refused = False
        if document["status"] == "running":
            refused = await self._enqueue_ready(workflow_id, document)
            if not refused:
                await self._maybe_complete(document, step_state)
        await self._scheduler.persistence.save_workflow_state(workflow_id, document)
        if refused:
            # No invocation will report these failures: settle them now. Ends
            # because a refused step is failed and never enqueued again.
            await self.advance(workflow_id)

    async def cancel(self, workflow_id: str) -> bool:
        document = await self._scheduler.persistence.get_workflow_state(workflow_id)
        if document is None:
            return False
        if document.get("status") in ("completed", "failed", "cancelled", "compensated"):
            return False
        step_state = document["state"]["steps"]
        for name, info in step_state.items():
            invocation_id = info.get("invocation_id")
            if invocation_id and info["status"] not in _TERMINAL_STEP_STATUSES:
                try:
                    await self._scheduler.handle_cancel(invocation_id)
                except Exception:
                    logger.debug("could not cancel step %s of %s", name, workflow_id)
            for member in info.get("fanout") or ():
                if member.get("invocation_id") and member["status"] not in _TERMINAL_STEP_STATUSES:
                    try:
                        await self._scheduler.handle_cancel(member["invocation_id"])
                    except Exception:
                        logger.debug("could not cancel fanout member of %s", name)
        document["status"] = "cancelled"
        await self._scheduler.persistence.save_workflow_state(workflow_id, document)
        return True

    # ------------------------------------------------------------------ #
    # Saga compensation (PRD 6.5 / WF-007)
    # ------------------------------------------------------------------ #
    async def _apply_failures(
        self,
        document: dict[str, Any],
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        blocking_failures = [
            step["name"]
            for step in steps
            if step_state[step["name"]]["status"] == "failed" and step.get("on_failure", "fail_workflow") == "fail_workflow"
        ]
        if not blocking_failures:
            return

        compensable = [
            step
            for step in steps
            if step_state[step["name"]]["status"] == "succeeded"
            and step_state[step["name"]].get("compensation")
            and step_state[step["name"]]["compensation"].get("task")
            and step_state[step["name"]]["compensation"].get("status") is None
        ]
        # Skip/cancel everything not yet terminal.
        workflow_id = document.get("id") or ""
        for step in steps:
            info = step_state[step["name"]]
            if info["status"] not in _TERMINAL_STEP_STATUSES:
                invocation_id = info.get("invocation_id")
                if invocation_id:
                    try:
                        await self._scheduler.handle_cancel(invocation_id)
                    except Exception:
                        logger.debug("cancel during failure propagation failed", exc_info=True)
                info["status"] = "cancelled"
                self._emit(
                    WorkflowStepCancelled(workflow_id=workflow_id, step_name=step["name"])
                )
            for member in info.get("fanout") or ():
                if member["status"] not in _TERMINAL_STEP_STATUSES:
                    member["status"] = "cancelled"
        for step in steps:
            if step_state[step["name"]]["status"] == "pending" and any(
                step_state[dep]["status"] in ("failed", "cancelled")
                for dep in step.get("depends_on", ())
                if step.get("condition", "all_success") == "all_success"
            ):
                step_state[step["name"]]["status"] = "skipped"
                self._emit(
                    WorkflowStepSkipped(workflow_id=workflow_id, step_name=step["name"])
                )

        if not compensable:
            document["status"] = "failed"
            document["state"]["failed_by"] = blocking_failures
            return

        # Persist the compensation plan and dispatch it strictly in reverse
        # completion order (saga, PRD 6.5). Compensation is explicitly NOT a
        # database rollback: it is a best-effort business-level undo whose
        # outcome is recorded here, one step at a time.
        document["state"]["failed_by"] = blocking_failures
        order = [step["name"] for step in reversed(compensable)]
        document["state"]["compensation_order"] = order
        head = step_state[order[0]]["compensation"]
        head_step = next(step for step in steps if step["name"] == order[0])
        try:
            handle = await self._scheduler.enqueue(
                head["task"],
                **dict(head_step.get("compensation_kwargs") or {}),
                workflow_id=document.get("id"),
                options={ACCEPTED_WORK: True},
            )
        except TypeError:
            handle = await self._scheduler.enqueue(head["task"])
        head["invocation_id"] = handle.id
        head["status"] = "running"
        document["status"] = "compensating"

    async def _settle_compensations(
        self,
        workflow_id: str,
        document: dict[str, Any],
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        """Drive the reverse-order compensation chain one step at a time."""
        order: list[str] = list(document["state"].get("compensation_order") or [])
        all_succeeded = bool(document["state"].get("compensated", True))
        progressed = False
        while order:
            head_name = order[0]
            comp = step_state.get(head_name, {}).get("compensation")
            if comp is None:
                order.pop(0)
                progressed = True
                continue
            invocation_id = comp.get("invocation_id")
            if comp.get("status") == "running" and invocation_id:
                invocation = await self._scheduler.persistence.get_invocation(invocation_id)
                if invocation is None:
                    comp["status"] = "unknown"
                elif invocation.status is TaskState.SUCCEEDED:
                    comp["status"] = "compensated"
                elif invocation.status in (TaskState.FAILED, TaskState.TIMED_OUT, TaskState.CANCELLED):
                    comp["status"] = "compensation_failed"
                    all_succeeded = False
                else:
                    break  # still in flight; wait for the next completion event
            if comp.get("status") == "running":
                break  # nothing to do yet
            order.pop(0)
            progressed = True
            if not order:
                break
            # Dispatch the next compensation in reverse order.
            next_name = order[0]
            next_comp = step_state[next_name]["compensation"]
            next_step = next(step for step in steps if step["name"] == next_name)
            try:
                handle = await self._scheduler.enqueue(
                    next_comp["task"],
                    **dict(next_step.get("compensation_kwargs") or {}),
                    workflow_id=document.get("id"),
                    options={ACCEPTED_WORK: True},
                )
            except TypeError:
                handle = await self._scheduler.enqueue(next_comp["task"])
            next_comp["invocation_id"] = handle.id
            next_comp["status"] = "running"
        if not order:
            document["state"]["compensated"] = all_succeeded
            document["state"]["compensation_order"] = []
            document["status"] = "failed"
        else:
            document["state"]["compensation_order"] = order
        if progressed or document["status"] == "failed":
            await self._scheduler.persistence.save_workflow_state(workflow_id, document)

    # ------------------------------------------------------------------ #
    # Suspension (PRD 6.6 / WF-006)
    # ------------------------------------------------------------------ #
    async def _suspend_on_wait_steps(
        self,
        document: dict[str, Any],
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        for step in steps:
            info = step_state[step["name"]]
            if info["status"] != "pending" or info.get("invocation_id"):
                continue
            wait_event = step.get("wait_for_event")
            if not wait_event or not self._deps_satisfied(step, step_state):
                continue
            info["status"] = "waiting"
            info["wait_event"] = wait_event
            info["wait_started_at"] = datetime.now(tz=UTC).isoformat()
            document["state"]["waiting_on"] = {
                "step": step["name"],
                "event_type": wait_event,
            }
            document["status"] = "suspended"
            return

    async def resume_with_event(
        self, workflow_id: str, *, event_type: str | None, payload: Any
    ) -> bool:
        """Resume a suspended workflow whose waiting step waits for *event_type*.

        ``event_type=None`` forces the resume regardless of the awaited event
        (manual operator override); the wait step then succeeds with *payload*.
        """
        document = await self._scheduler.persistence.get_workflow_state(workflow_id)
        if document is None or document.get("status") != "suspended":
            return False
        waiting_on = (document.get("state") or {}).get("waiting_on") or {}
        if event_type is not None and waiting_on.get("event_type") != event_type:
            return False
        step_state = document["state"]["steps"]
        step_name = waiting_on.get("step")
        if step_name and step_name in step_state:
            info = step_state[step_name]
            info["status"] = "succeeded"
            info["invocation_id"] = None
            info["result_payload"] = payload
        document["state"].pop("waiting_on", None)
        document["status"] = "running"
        await self._scheduler.persistence.save_workflow_state(workflow_id, document)
        await self.advance(workflow_id)
        return True

    # ------------------------------------------------------------------ #
    # Node retry (WF-004)
    # ------------------------------------------------------------------ #
    async def retry(self, workflow_id: str) -> bool:
        """Reset failed nodes to pending without touching succeeded ones."""
        document = await self._scheduler.persistence.get_workflow_state(workflow_id)
        if document is None:
            return False
        if document.get("status") not in ("failed", "compensated"):
            return False
        step_state = document["state"]["steps"]
        for step in document["definition"]["steps"]:
            info = step_state[step["name"]]
            if info["status"] in ("failed", "skipped", "cancelled"):
                # Work that was enqueued before stays accepted.
                info["accepted"] = bool(info.get("accepted") or info.get("invocation_id"))
                info["status"] = "pending"
                info["invocation_id"] = None
                info["error"] = None
                for member in info.get("fanout") or ():
                    member["accepted"] = bool(
                        member.get("accepted") or member.get("invocation_id")
                    )
                    member["invocation_id"] = None
                    member["status"] = "pending"
        document["state"].pop("failed_by", None)
        document["status"] = "running"
        await self._scheduler.persistence.save_workflow_state(workflow_id, document)
        await self.advance(workflow_id)
        return True

    # ------------------------------------------------------------------ #
    # Visualization (PRD 16.4)
    # ------------------------------------------------------------------ #
    def graph(self, document: dict[str, Any]) -> dict[str, Any]:
        """Serializable nodes/edges/state view of a workflow execution."""
        steps = document["definition"]["steps"]
        step_state = document.get("state", {}).get("steps", {})
        nodes = []
        edges = []
        for step in steps:
            info = step_state.get(step["name"], {})
            node: dict[str, Any] = {
                "name": step["name"],
                "task": step.get("task"),
                "status": info.get("status", "pending"),
                "depends_on": list(step.get("depends_on", ())),
                "on_failure": step.get("on_failure", "fail_workflow"),
                "error": info.get("error"),
            }
            if step.get("compensation"):
                node["compensation"] = step["compensation"]
                node["compensation_status"] = (info.get("compensation") or {}).get("status")
            if step.get("wait_for_event"):
                node["wait_for_event"] = step["wait_for_event"]
            if info.get("fanout"):
                node["fanout"] = [
                    {"name": m["name"], "status": m["status"]} for m in info["fanout"]
                ]
            nodes.append(node)
            for dep in step.get("depends_on", ()):
                edges.append({"from": dep, "to": step["name"]})
        return {
            "workflow_id": document.get("id"),
            "name": document.get("definition", {}).get("name"),
            "version": document.get("definition", {}).get("version"),
            "status": document.get("status"),
            "nodes": nodes,
            "edges": edges,
        }

    # ------------------------------------------------------------------ #
    async def _sync_invocation_statuses(
        self,
        workflow_id: str,
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        for step in steps:
            info = step_state[step["name"]]
            previous = info["status"]
            invocation_id = info.get("invocation_id")
            if not invocation_id or info["status"] in _TERMINAL_STEP_STATUSES:
                # Map steps: aggregate fanout members.
                if info.get("fanout") and info["status"] != "succeeded":
                    await self._sync_fanout(info)
                self._emit_step_transition(workflow_id, step, info, previous)
                continue
            invocation = await self._scheduler.persistence.get_invocation(invocation_id)
            if invocation is None:
                continue
            info["status"] = _map_status(invocation.status)
            if invocation.last_error:
                info["error"] = invocation.last_error
            if info.get("fanout"):
                await self._sync_fanout(info)
            self._emit_step_transition(workflow_id, step, info, previous)

    async def _sync_fanout(self, info: dict[str, Any]) -> None:
        members = info.get("fanout") or []
        for member in members:
            member_id = member.get("invocation_id")
            if not member_id or member["status"] in _TERMINAL_STEP_STATUSES:
                continue
            invocation = await self._scheduler.persistence.get_invocation(member_id)
            if invocation is None:
                continue
            member["status"] = _map_status(invocation.status)
            if invocation.last_error:
                member["error"] = invocation.last_error
        statuses = [member["status"] for member in members]
        if statuses and all(s == "succeeded" for s in statuses):
            info["status"] = "succeeded"
        elif any(s == "failed" for s in statuses):
            info["status"] = "failed"
            first_error = next((m.get("error") for m in members if m.get("error")), None)
            if first_error:
                info["error"] = first_error
        elif statuses and all(s in _TERMINAL_STEP_STATUSES for s in statuses):
            info["status"] = "failed"

    def _settle_empty_maps(
        self,
        workflow_id: str,
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        """Succeed ready map steps without items: no invocation will ever do it."""
        settled = True
        while settled:  # one empty map can make another one ready
            settled = False
            for step in steps:
                info = step_state[step["name"]]
                if (
                    step.get("map_over") != []
                    or info["status"] != "pending"
                    or step.get("wait_for_event")
                    or not self._deps_satisfied(step, step_state)
                ):
                    continue
                info["status"] = "succeeded"
                self._emit_step_transition(workflow_id, step, info, "pending")
                settled = True

    async def _enqueue_ready(self, workflow_id: str, document: dict[str, Any]) -> bool:
        """Enqueue every ready step; the caller persists the document.

        A step over the payload limit is failed with that error. Returns
        whether there was one.
        """
        refused = False
        steps = document["definition"]["steps"]
        step_state = document["state"]["steps"]
        for step in steps:
            info = step_state[step["name"]]
            if info["status"] != "pending" or info.get("invocation_id"):
                continue
            if not self._deps_satisfied(step, step_state):
                continue
            if step.get("map_over") is not None:
                refused |= await self._enqueue_map_step(workflow_id, document, step, info)
                self._emit(
                    WorkflowStepStarted(
                        workflow_id=workflow_id,
                        step_name=step["name"],
                        task_name=step.get("task") or "",
                    )
                )
                continue
            succeeded_parents = [
                step_state[dep]
                for dep in step.get("depends_on", ())
                if step_state[dep]["status"] == "succeeded"
            ]
            parent_ids = [
                parent["invocation_id"]
                for parent in succeeded_parents
                if parent.get("invocation_id")
            ]
            kwargs = dict(step.get("kwargs") or {})
            args = list(step.get("args") or ())
            if not args:
                if succeeded_parents:
                    # Documented chaining rule (PRD 13.1): a step that declares
                    # no arguments receives the previous successful step's
                    # return value; a join (multiple dependencies) receives the
                    # ordered list of all parent results.
                    if len(succeeded_parents) == 1:
                        parent_result = await self._step_result(succeeded_parents[0])
                        if parent_result is not None:
                            args = [parent_result]
                    else:
                        parent_results = [
                            await self._step_result(parent) for parent in succeeded_parents
                        ]
                        args = [parent_results]
                elif not step.get("depends_on"):
                    args = list(document["definition"].get("inputs") or [])
            invoke_kwargs: dict[str, Any] = {
                "workflow_id": workflow_id,
                "parent_task_id": parent_ids[-1] if parent_ids else None,
            }
            if step.get("queue"):
                invoke_kwargs["queue"] = step["queue"]
            if step.get("timeout") is not None:
                invoke_kwargs["timeout"] = step["timeout"]
            if info.get("accepted"):
                invoke_kwargs["options"] = {ACCEPTED_WORK: True}
            try:
                handle = await self._scheduler.enqueue(
                    step["task"], *args, **kwargs, **invoke_kwargs
                )
            except PayloadTooLargeError as exc:
                refused = True
                info["status"] = "failed"
                info["error"] = f"{type(exc).__name__}: {exc}"
                self._emit_step_transition(workflow_id, step, info, "pending")
                continue
            info["invocation_id"] = handle.id
            info["status"] = "running"
            self._emit(
                WorkflowStepStarted(
                    workflow_id=workflow_id,
                    step_name=step["name"],
                    task_name=step.get("task") or "",
                    invocation_id=handle.id,
                )
            )
        return refused

    async def _enqueue_map_step(
        self,
        workflow_id: str,
        document: dict[str, Any],
        step: dict[str, Any],
        info: dict[str, Any],
    ) -> bool:
        """Fan-out (PRD 6.2 Map): one invocation per item, fan-in the list.

        Returns whether an item was refused for its payload size.
        """
        refused = False
        members = info.get("fanout") or []
        for member in members:
            if member.get("invocation_id") and member["status"] not in ("pending",):
                continue
            item_args = [member["item"]] if not step.get("args") else list(step.get("args") or ())
            invoke_kwargs: dict[str, Any] = {"workflow_id": workflow_id}
            if step.get("queue"):
                invoke_kwargs["queue"] = step["queue"]
            if step.get("timeout") is not None:
                invoke_kwargs["timeout"] = step["timeout"]
            if member.get("accepted"):
                invoke_kwargs["options"] = {ACCEPTED_WORK: True}
            try:
                handle = await self._scheduler.enqueue(
                    step["task"], *item_args, **dict(step.get("kwargs") or {}), **invoke_kwargs
                )
            except PayloadTooLargeError as exc:
                refused = True
                member["status"] = "failed"
                member["error"] = f"{type(exc).__name__}: {exc}"
                continue
            member["invocation_id"] = handle.id
            member["status"] = "running"
        info["status"] = "running"
        return refused

    async def _step_result(self, info: dict[str, Any]) -> Any:
        """A succeeded step's result: map list, event payload or return value."""
        if "result_payload" in info:
            return info["result_payload"]
        if "fanout" in info:
            return [await self._parent_result(m["invocation_id"]) for m in info["fanout"]]
        return await self._parent_result(info["invocation_id"])

    async def _parent_result(self, invocation_id: str) -> Any:
        """Fetch a parent step's return value from the result store."""
        record = await self._scheduler.results.get_result(invocation_id)
        if record is None or record.result_type != "return":
            return None
        try:
            serializer = self._scheduler.serializers.get(record.format)
            return serializer.deserialize(record.payload)
        except Exception:
            logger.debug("could not deserialize parent result %s", invocation_id, exc_info=True)
            return None

    def _deps_satisfied(self, step: dict[str, Any], step_state: dict[str, dict[str, Any]]) -> bool:
        deps = step.get("depends_on", ())
        if not deps:
            return True
        statuses = [step_state[dep]["status"] for dep in deps]
        if step.get("condition", "all_success") == "any_success":
            return any(status == "succeeded" for status in statuses)
        return all(status == "succeeded" for status in statuses)

    async def _skip_unsatisfiable_steps(
        self,
        workflow_id: str,
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        """Mark steps whose dependencies are terminal but unsatisfied as skipped."""
        for step in steps:
            info = step_state[step["name"]]
            if info["status"] != "pending" or info.get("invocation_id"):
                continue
            deps = step.get("depends_on", ())
            if not deps:
                continue
            if all(step_state[d]["status"] in _TERMINAL_STEP_STATUSES for d in deps):
                if not self._deps_satisfied(step, step_state):
                    info["status"] = "skipped"
                    self._emit(
                        WorkflowStepSkipped(workflow_id=workflow_id, step_name=step["name"])
                    )

    async def _maybe_complete(
        self,
        document: dict[str, Any],
        step_state: dict[str, dict[str, Any]],
    ) -> None:
        if document["status"] != "running":
            return
        for info in step_state.values():
            if info["status"] not in _TERMINAL_STEP_STATUSES:
                return
        # Blocking failures (recorded by _apply_failures) fail the workflow;
        # non-blocking (on_failure="continue") failures only taint steps.
        document["status"] = "failed" if document["state"].get("failed_by") else "completed"

    # ------------------------------------------------------------------ #
    # Lifecycle event emission (best-effort; never affects execution)
    # ------------------------------------------------------------------ #
    def _emit(self, event: Any) -> None:
        bus = getattr(self._scheduler, "events", None)
        if bus is not None:
            bus.emit(event)

    def _emit_step_transition(
        self,
        workflow_id: str,
        step: dict[str, Any],
        info: dict[str, Any],
        previous: str,
    ) -> None:
        current = info["status"]
        if current == previous:
            return
        name = step["name"]
        invocation_id = info.get("invocation_id")
        if current == "succeeded":
            self._emit(
                WorkflowStepSucceeded(
                    workflow_id=workflow_id, step_name=name, invocation_id=invocation_id
                )
            )
        elif current == "failed":
            self._emit(
                WorkflowStepFailed(
                    workflow_id=workflow_id,
                    step_name=name,
                    invocation_id=invocation_id,
                    error=info.get("error") or "",
                )
            )
        elif current == "skipped":
            self._emit(WorkflowStepSkipped(workflow_id=workflow_id, step_name=name))
        elif current == "cancelled":
            self._emit(WorkflowStepCancelled(workflow_id=workflow_id, step_name=name))


def _map_status(state: TaskState) -> str:
    if state is TaskState.SUCCEEDED:
        return "succeeded"
    if state in (TaskState.FAILED, TaskState.TIMED_OUT):
        return "failed"
    if state is TaskState.CANCELLED:
        return "cancelled"
    if state in (TaskState.PENDING, TaskState.SCHEDULED):
        return "pending"
    return "running"
