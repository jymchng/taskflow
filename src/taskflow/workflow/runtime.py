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
  until the matching application event is emitted; a step that also has a
  task then runs it. ``wait_timeout`` fails the step when no event came in
  time; ``recover`` applies it (PRD 6.6);
* ``map_over`` steps fan out into per-item invocations and fan in an ordered
  result list (PRD 6.2 Map);
* ``retry_workflow`` resets failed nodes without re-executing succeeded ones
  (WF-004);
* steps can be appended while the workflow runs (WF-009): the addition is
  DAG-validated against the existing definition, persisted, then scheduled by
  the normal advance path;
* the definition version is recorded on every execution (WF-008);
* every transition is a compare-and-set on the document ``revision``: it is
  computed on a private copy, saved, and only the winner runs its side
  effects; a loser reloads and starts over. Steps are *reserved* first (the
  invocation id is saved, then enqueued), so concurrent completions cannot
  enqueue a step twice;
* a crash between reserving and enqueuing leaves a reservation without an
  invocation. Once it is older than the dispatch lease, the next advance
  enqueues it again under the same id. ``recover`` (driven by the engine)
  provides that advance when no completion event will;
* a reservation refused for its payload size fails its step or map member in
  a transition of its own (a crash before that is recovered as above, and
  refused again);
* delivery of member tasks is at-least-once; workflow coordination itself is
  *not* a durable-execution engine and needs a running scheduler.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from taskflow._utils import new_id
from taskflow.core.states import TaskState
from taskflow.core.task import TaskDefinition
from taskflow.events.events import (
    WorkflowStepCancelled,
    WorkflowStepFailed,
    WorkflowStepSkipped,
    WorkflowStepStarted,
    WorkflowStepSucceeded,
)
from taskflow.exceptions import ConfigurationError, PayloadTooLargeError, TaskflowError
from taskflow.secrets import REDACTED, redact_arguments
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

# A reservation this old without an invocation belongs to a crashed process.
# The process that made it stops dispatching at half the lease, so the two
# never overlap unless a single enqueue call stalls for the other half.
_DISPATCH_LEASE_SECONDS = 60.0
# While enqueuing a batch, look for a concurrent cancellation at most this often.
_CANCEL_CHECK_SECONDS = 0.1
# Every lost compare-and-set means another process made progress, so running
# out of attempts means the backend is broken, not busy.
_MAX_SAVE_ATTEMPTS = 100
# Documents held in memory at a time while an event is delivered.
_SCAN_BATCH = 100


@dataclass(frozen=True, slots=True)
class _Dispatch:
    """One reserved invocation to enqueue."""

    kind: str  # "step" | "member" | "compensation"
    step_name: str
    index: int = 0  # map member

    def slot(self, document: dict[str, Any]) -> dict[str, Any]:
        """The part of the document holding this invocation's reservation."""
        info: dict[str, Any] = document["state"]["steps"][self.step_name]
        if self.kind == "member":
            member: dict[str, Any] = info["fanout"][self.index]
            return member
        if self.kind == "compensation":
            compensation: dict[str, Any] = info["compensation"]
            return compensation
        return info


@dataclass(slots=True)
class _Effects:
    """What a transition does to the outside world, once its save has won."""

    now: datetime
    events: list[Any] = field(default_factory=list)
    cancels: list[str] = field(default_factory=list)
    dispatches: list[_Dispatch] = field(default_factory=list)

    def reserve(self, document: dict[str, Any], dispatch: _Dispatch) -> str:
        """Assign the invocation id now; enqueue it after the save."""
        slot = dispatch.slot(document)
        invocation_id = new_id("inv")
        slot["invocation_id"] = invocation_id
        slot["status"] = "running"
        slot["reserved_at"] = self.now.isoformat()
        self.dispatches.append(dispatch)
        return invocation_id

    def check_reservation(self, document: dict[str, Any], dispatch: _Dispatch) -> None:
        """Dispatch a reservation again when its owner crashed before enqueuing."""
        slot = dispatch.slot(document)
        reserved_at = slot.get("reserved_at")
        if reserved_at is None:
            return  # not made by a reservation, or its invocation was seen
        if (self.now - datetime.fromisoformat(reserved_at)).total_seconds() < _DISPATCH_LEASE_SECONDS:
            return
        logger.warning(
            "workflow %s: invocation %s of step %s was reserved but never enqueued; enqueuing it",
            document.get("id"),
            slot["invocation_id"],
            dispatch.step_name,
        )
        slot["reserved_at"] = self.now.isoformat()
        self.dispatches.append(dispatch)


class WorkflowRuntime:
    """Creates and advances workflow executions."""

    def __init__(self, scheduler: Any) -> None:
        self._scheduler = scheduler
        self._recovery_rounds: dict[str, AsyncIterator[list[dict[str, Any]]]] = {}
        self._recovery_lock = asyncio.Lock()

    # ------------------------------------------------------------------ #
    # Atomic transitions
    # ------------------------------------------------------------------ #
    async def _transition(
        self,
        workflow_id: str,
        change: Callable[[dict[str, Any], _Effects], Awaitable[bool]],
    ) -> bool:
        """Apply *change* to the document atomically, then run its effects.

        *change* edits the document it is given and may run several times, so
        it must record side effects in the :class:`_Effects` instead of
        performing them. Returns its result (``False`` for a missing workflow).
        """
        persistence = self._scheduler.persistence
        for attempt in range(_MAX_SAVE_ATTEMPTS):
            document = await persistence.get_workflow_state(workflow_id)
            if document is None:
                logger.warning("workflow %s has no persisted state", workflow_id)
                return False
            before = copy.deepcopy(document)
            effects = _Effects(now=await persistence.now())
            result = await change(document, effects)
            if document == before:
                return result
            if await persistence.save_workflow_state(
                workflow_id, document, expected_revision=int(before.get("revision") or 0)
            ):
                await self._run_effects(workflow_id, document, effects)
                return result
            await asyncio.sleep(random.uniform(0.0, min(0.1, 0.001 * 2 ** min(attempt, 7))))
        raise TaskflowError(f"workflow {workflow_id} could not be saved: too many conflicts")

    async def _run_effects(
        self, workflow_id: str, document: dict[str, Any], effects: _Effects
    ) -> None:
        deadline = time.monotonic() + _DISPATCH_LEASE_SECONDS / 2
        for event in effects.events:
            self._emit(event)
        for invocation_id in effects.cancels:
            await self._cancel_invocation(workflow_id, invocation_id)
        first_error: Exception | None = None
        replaced: list[tuple[_Dispatch, str, str]] = []
        refused: list[tuple[_Dispatch, str, str]] = []
        enqueued: list[tuple[_Dispatch, str]] = []
        revoked: set[str] = set()
        checked_at = time.monotonic()
        for index, dispatch in enumerate(effects.dispatches):
            if time.monotonic() > deadline:
                logger.warning("workflow %s: dispatch is slow; recovery will finish it", workflow_id)
                break
            reserved = dispatch.slot(document)["invocation_id"]
            if time.monotonic() - checked_at >= _CANCEL_CHECK_SECONDS:
                waiting = [
                    (d, d.slot(document)["invocation_id"]) for d in effects.dispatches[index:]
                ]
                revoked = await self._revoked(workflow_id, waiting)
                checked_at = time.monotonic()
            if reserved in revoked:
                continue
            try:
                actual = await self._dispatch(workflow_id, document, dispatch)
            except PayloadTooLargeError as exc:
                # Enqueuing it again cannot help, unlike the errors below.
                refused.append((dispatch, reserved, f"{type(exc).__name__}: {exc}"))
                continue
            except Exception as exc:
                # The reservation stays; it is retried once its lease expires.
                logger.warning(
                    "workflow %s: could not enqueue step %s", workflow_id, dispatch.step_name
                )
                first_error = first_error or exc
                continue
            if actual != reserved:
                replaced.append((dispatch, reserved, actual))
            else:
                enqueued.append((dispatch, reserved))
        # A cancellation that ran before the enqueue found no invocation to
        # cancel. One that runs after this check finds it, so none is missed.
        for invocation_id in await self._revoked(workflow_id, enqueued):
            await self._cancel_invocation(workflow_id, invocation_id)
        if replaced:
            await self._adopt(workflow_id, replaced)
        if refused:
            await self._fail_refused(workflow_id, refused)
        if first_error is not None:
            raise first_error

    async def _cancel_invocation(self, workflow_id: str, invocation_id: str) -> None:
        try:
            await self._scheduler.handle_cancel(invocation_id)
        except Exception:
            logger.debug("could not cancel %s of %s", invocation_id, workflow_id, exc_info=True)

    async def _revoked(
        self, workflow_id: str, reservations: list[tuple[_Dispatch, str]]
    ) -> set[str]:
        """The step and member reservations cancelled since they were saved."""
        reservations = [r for r in reservations if r[0].kind != "compensation"]
        if not reservations:
            return set()
        try:
            document = await self._scheduler.persistence.get_workflow_state(workflow_id)
        except Exception:
            logger.warning("workflow %s: could not check for a cancellation", workflow_id)
            return set()
        if document is None:
            return set()
        revoked = set()
        for dispatch, invocation_id in reservations:
            slot = dispatch.slot(document)
            if slot.get("invocation_id") != invocation_id or slot["status"] == "cancelled":
                revoked.add(invocation_id)
        return revoked

    async def _adopt(self, workflow_id: str, replaced: list[tuple[_Dispatch, str, str]]) -> None:
        """Follow the invocations an ``idempotency_key`` resolved to instead."""

        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            for dispatch, reserved, actual in replaced:
                slot = dispatch.slot(document)
                if slot.get("invocation_id") == reserved:
                    slot["invocation_id"] = actual
            return True

        await self._transition(workflow_id, change)
        await self.advance(workflow_id)  # they may have finished already

    async def _fail_refused(
        self, workflow_id: str, refused: list[tuple[_Dispatch, str, str]]
    ) -> None:
        """Fail the steps and map members whose payload was too large."""

        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            steps = {step["name"]: step for step in document["definition"]["steps"]}
            for dispatch, reserved, error in refused:
                slot = dispatch.slot(document)
                if slot.get("invocation_id") != reserved or slot["status"] != "running":
                    continue  # cancelled or retried since
                if await self._scheduler.persistence.get_invocation(reserved) is not None:
                    continue  # enqueued by a process with a higher limit
                slot.update(status="failed", error=error, invocation_id=None)
                slot.pop("reserved_at", None)
                if dispatch.kind == "step":
                    step = steps[dispatch.step_name]
                    self._step_transition(document, step, slot, "running", effects)
            return True

        await self._transition(workflow_id, change)
        await self.advance(workflow_id)  # no completion event will do it

    async def recover(self, *, limit: int = 100) -> None:
        """Advance workflows whose completion event was lost; time out waits.

        Bounded: each call visits up to *limit* workflows per status and the
        next call continues with the others, so each is visited once a round.
        """
        for status in ("running", "compensating", "suspended"):
            for document in await self._next_recovery_batch(status, limit):
                workflow_id = document.get("id")
                if workflow_id is None:
                    continue
                try:
                    if status == "suspended":
                        await self.expire_waits(workflow_id)
                    else:
                        await self.advance(workflow_id)
                except Exception:
                    logger.exception("workflow %s recovery failed", workflow_id)

    async def _next_recovery_batch(self, status: str, limit: int) -> list[dict[str, Any]]:
        """Continue this status' round, or start the next one when it is over."""
        async with self._recovery_lock:  # overlapping passes share the round
            try:
                if (current := self._recovery_rounds.get(status)) is not None:
                    async for batch in current:
                        return batch
                self._recovery_rounds[status] = started = self._iterate((status,), limit)
                async for batch in started:
                    return batch
                del self._recovery_rounds[status]
            except BaseException:
                self._recovery_rounds.pop(status, None)  # start over next time
                raise
            return []

    def _iterate(
        self, statuses: tuple[str, ...], batch_size: int
    ) -> AsyncIterator[list[dict[str, Any]]]:
        persistence = self._scheduler.persistence
        if getattr(persistence, "iter_workflows", None) is None:
            return self._iterate_pages(statuses, batch_size)
        iterator: AsyncIterator[list[dict[str, Any]]] = persistence.iter_workflows(
            statuses, batch_size=batch_size
        )
        return iterator

    async def _iterate_pages(
        self, statuses: tuple[str, ...], batch_size: int
    ) -> AsyncIterator[list[dict[str, Any]]]:
        """For third-party backends without ``iter_workflows``: may skip workflows
        that change status meanwhile."""
        for status in statuses:
            offset = 0
            while True:
                page = await self._scheduler.persistence.list_workflows(
                    status=status, limit=batch_size, offset=offset
                )
                if not page.items:
                    break
                offset += len(page.items)
                yield page.items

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
        # The first save already holds the first steps' reservations: until then
        # nobody else can see the workflow, so there is no state to compare with.
        persistence = self._scheduler.persistence
        effects = _Effects(now=await persistence.now())
        await self._advance(document, effects)
        await persistence.save_workflow_state(workflow_id, document)
        try:
            # Read back: tasks get their arguments in the form the store keeps.
            saved = await persistence.get_workflow_state(workflow_id)
            await self._run_effects(workflow_id, saved or document, effects)
        except Exception:
            # The caller gets no handle, so recovery must not run it later.
            await self.cancel(workflow_id)
            raise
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

        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            if document.get("status") not in _STEP_ADDABLE_STATUSES:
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
            return True

        if not await self._transition(workflow_id, change):
            return False
        await self.advance(workflow_id)
        return True

    def _check_step_payload(self, step: dict[str, Any], inputs: list[Any]) -> None:
        """Refuse a definition with arguments over the payload limit up front.

        Arguments received from a previous step or an event are only known,
        and checked, when the step is enqueued.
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
        if not args and not step.get("depends_on") and not step.get("wait_for_event"):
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
        """Move a workflow as far as its finished invocations allow."""
        await self._transition(workflow_id, self._advance)

    async def _advance(self, document: dict[str, Any], effects: _Effects) -> bool:
        if document.get("status") not in ("running", "compensating"):
            return False
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]

        await self._sync_invocation_statuses(document, effects)
        if document["status"] == "compensating":
            await self._settle_compensations(document, effects)
            return True

        self._apply_failures(document, effects)
        if document["status"] != "running":
            return True
        while True:
            self._settle_empty_maps(document, effects)
            self._skip_unsatisfiable_steps(document, effects)
            if not self._open_waits(document, effects):
                break
        self._suspend_if_waiting(document)
        if document["status"] == "running":
            self._reserve_ready(document, effects)
            self._maybe_complete(document, step_state)
        return True

    async def cancel(self, workflow_id: str) -> bool:
        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            if document.get("status") in ("completed", "failed", "cancelled", "compensated"):
                return False
            await self._sync_invocation_statuses(document, effects)
            effects.dispatches.clear()
            self._cancel_unfinished(document, effects)
            document["status"] = "cancelled"
            return True

        return await self._transition(workflow_id, change)

    def _cancel_unfinished(self, document: dict[str, Any], effects: _Effects) -> None:
        for name, info in document["state"]["steps"].items():
            for member in info.get("fanout") or ():
                if member["status"] not in _TERMINAL_STEP_STATUSES:
                    if member.get("invocation_id"):
                        effects.cancels.append(member["invocation_id"])
                    member["status"] = "cancelled"
            if info["status"] not in _TERMINAL_STEP_STATUSES:
                if info.get("invocation_id"):
                    effects.cancels.append(info["invocation_id"])
                info["status"] = "cancelled"
                effects.events.append(
                    WorkflowStepCancelled(workflow_id=document.get("id") or "", step_name=name)
                )

    # ------------------------------------------------------------------ #
    # Saga compensation (PRD 6.5 / WF-007)
    # ------------------------------------------------------------------ #
    def _apply_failures(self, document: dict[str, Any], effects: _Effects) -> None:
        steps: list[dict[str, Any]] = document["definition"]["steps"]
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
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
        self._cancel_unfinished(document, effects)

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
        effects.reserve(document, _Dispatch("compensation", order[0]))
        document["status"] = "compensating"

    async def _settle_compensations(self, document: dict[str, Any], effects: _Effects) -> None:
        """Drive the reverse-order compensation chain one step at a time."""
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
        order: list[str] = list(document["state"].get("compensation_order") or [])
        all_succeeded = bool(document["state"].get("compensated", True))
        while order:
            head_name = order[0]
            comp = step_state.get(head_name, {}).get("compensation")
            if comp is None:
                order.pop(0)
                continue
            invocation_id = comp.get("invocation_id")
            if comp.get("status") == "running" and invocation_id:
                invocation = await self._scheduler.persistence.get_invocation(invocation_id)
                if invocation is None and comp.get("reserved_at"):
                    effects.check_reservation(document, _Dispatch("compensation", head_name))
                    break  # not enqueued yet
                comp.pop("reserved_at", None)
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
            if not order:
                break
            # Dispatch the next compensation in reverse order.
            effects.reserve(document, _Dispatch("compensation", order[0]))
        document["state"]["compensation_order"] = order
        if not order:
            document["state"]["compensated"] = all_succeeded
            document["status"] = "failed"

    # ------------------------------------------------------------------ #
    # Suspension (PRD 6.6 / WF-006)
    # ------------------------------------------------------------------ #
    def _open_waits(self, document: dict[str, Any], effects: _Effects) -> bool:
        """Start waiting on every ready wait step.

        Returns whether an event kept from earlier ended a wait at once, which
        can make other steps ready.
        """
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
        ended = False
        for step in document["definition"]["steps"]:
            info = step_state[step["name"]]
            wait_event = step.get("wait_for_event")
            if (
                not wait_event
                or info["status"] != "pending"
                or info.get("invocation_id")
                or "event_payload" in info  # its event arrived; the task is due
                or not self._deps_satisfied(step, step_state)
            ):
                continue
            if "early_event" in info:
                self._end_wait(document, step, info.pop("early_event"), effects)
                ended = True
                continue
            info["status"] = "waiting"
            info["wait_event"] = wait_event
            info["wait_started_at"] = effects.now.isoformat()
            self._set_wait_deadline(step, info, effects)
        return ended

    def _set_wait_deadline(
        self, step: dict[str, Any], info: dict[str, Any], effects: _Effects
    ) -> None:
        if step.get("wait_timeout") is not None:
            deadline = effects.now + timedelta(seconds=float(step["wait_timeout"]))
            info["wait_deadline"] = deadline.isoformat()

    def _suspend_if_waiting(self, document: dict[str, Any]) -> None:
        """Park the workflow while any step waits; ``waiting_on`` names the first."""
        for step in document["definition"]["steps"]:
            if document["state"]["steps"][step["name"]]["status"] == "waiting":
                document["state"]["waiting_on"] = {
                    "step": step["name"],
                    "event_type": step.get("wait_for_event"),
                }
                document["status"] = "suspended"
                return

    def _end_wait(
        self, document: dict[str, Any], step: dict[str, Any], payload: Any, effects: _Effects
    ) -> None:
        """The awaited event arrived: succeed, or let the step's task run."""
        info = document["state"]["steps"][step["name"]]
        previous = info["status"]
        info["invocation_id"] = None
        if step.get("task"):
            info["status"] = "pending"
            info["event_payload"] = payload
        else:
            info["status"] = "succeeded"
            info["result_payload"] = payload
            self._step_transition(document, step, info, previous, effects)

    def _expire_waits(self, document: dict[str, Any], effects: _Effects) -> bool:
        """Fail the steps whose ``wait_timeout`` has passed."""
        expired = False
        for step in document["definition"]["steps"]:
            info = document["state"]["steps"][step["name"]]
            if info["status"] != "waiting":
                continue
            if "wait_deadline" not in info:
                # Suspended by a version that did not enforce timeouts: start
                # counting now instead of failing every old wait at once.
                self._set_wait_deadline(step, info, effects)
            elif effects.now >= datetime.fromisoformat(info["wait_deadline"]):
                info["status"] = "failed"
                info["error"] = (
                    f"timed out after {step.get('wait_timeout')}s waiting for event "
                    f"{step.get('wait_for_event')!r}"
                )
                self._step_transition(document, step, info, "waiting", effects)
                expired = True
        return expired

    async def expire_waits(self, workflow_id: str) -> None:
        """Apply the ``wait_timeout`` of a suspended workflow's waiting steps."""

        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            if document.get("status") != "suspended" or not self._expire_waits(document, effects):
                return False
            return await self._wake(document, effects)

        await self._transition(workflow_id, change)

    async def _wake(self, document: dict[str, Any], effects: _Effects) -> bool:
        """Continue after a wait ended, in the same save.

        Were the workflow saved as running first, an event for another step
        that still waits could arrive in between and find nothing suspended.
        """
        document["state"].pop("waiting_on", None)
        document["state"]["resumed_at"] = effects.now.isoformat()
        document["status"] = "running"
        return await self._advance(document, effects)

    async def deliver_event(self, event_type: str, payload: Any) -> int:
        """Hand an event to every workflow suspended now; returns how many resumed.

        Delivery takes a while, and workflows may resume for another reason
        meanwhile. Those are visited too, because they were suspended when the
        event was emitted.
        """
        resumed = 0
        try:
            since = await self._scheduler.persistence.now()
            async for batch in self._iterate(("suspended", "running"), _SCAN_BATCH):
                for document in batch:
                    if not _concerns(document, event_type, since):
                        continue
                    try:
                        resumed += await self.resume_with_event(
                            document["id"], event_type=event_type, payload=payload, since=since
                        )
                    except Exception:
                        logger.exception(
                            "failed to resume workflow %s on event %s", document["id"], event_type
                        )
        except Exception:
            logger.exception("event %s did not reach every suspended workflow", event_type)
        return resumed

    async def resume_with_event(
        self,
        workflow_id: str,
        *,
        event_type: str | None,
        payload: Any,
        since: datetime | None = None,
    ) -> bool:
        """Hand an event to a suspended workflow; ``True`` when a wait ended.

        Every step waiting for *event_type* gets it. If none does, the event is
        kept for the first later step that will wait for it. ``event_type=None``
        is the operator override: it ends the wait named by ``waiting_on``, even
        past its timeout. A workflow that was suspended at *since* and is running
        by now only keeps the event.
        """

        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            step_state = document["state"]["steps"]
            steps = document["definition"]["steps"]
            if document.get("status") != "suspended":
                if event_type is not None and since is not None and _resumed_after(document, since):
                    self._keep_event(steps, step_state, event_type, payload)
                return False
            woke = event_type is not None and self._expire_waits(document, effects)
            if event_type is None:
                name = (document["state"].get("waiting_on") or {}).get("step")
                waiting = [step for step in steps if step["name"] == name]
            else:
                waiting = [step for step in steps if step.get("wait_for_event") == event_type]
            targets = [s for s in waiting if step_state[s["name"]]["status"] == "waiting"]
            for step in targets:
                self._end_wait(document, step, payload, effects)
            resumed = bool(targets) or event_type is None
            if not resumed:
                self._keep_event(steps, step_state, event_type, payload)
            if resumed or woke:
                await self._wake(document, effects)
            return resumed

        return await self._transition(workflow_id, change)

    def _keep_event(
        self,
        steps: list[dict[str, Any]],
        step_state: dict[str, dict[str, Any]],
        event_type: str | None,
        payload: Any,
    ) -> None:
        """Keep an event for the first step that will wait for it."""
        for step in steps:
            info = step_state[step["name"]]
            if (
                step.get("wait_for_event") == event_type
                and info["status"] == "pending"
                and not info.keys() & {"early_event", "event_payload"}
            ):
                info["early_event"] = payload
                return

    # ------------------------------------------------------------------ #
    # Node retry (WF-004)
    # ------------------------------------------------------------------ #
    async def retry(self, workflow_id: str) -> bool:
        """Reset failed nodes to pending without touching succeeded ones.

        Raises ``TaskNotFoundError``, and changes nothing, when a step it would
        enqueue has a task this process does not know.
        """

        async def change(document: dict[str, Any], effects: _Effects) -> bool:
            if document.get("status") not in ("failed", "compensated"):
                return False
            step_state = document["state"]["steps"]
            await self._require_kept_steps(workflow_id, step_state)
            for step in document["definition"]["steps"]:
                info = step_state[step["name"]]
                if info["status"] in ("failed", "skipped", "cancelled"):
                    info["accepted"] = await self._was_accepted(info)
                    info["status"] = "pending"
                    info["invocation_id"] = None
                    info["error"] = None
                    info.pop("wait_deadline", None)
                    for member in info.get("fanout") or ():
                        member["accepted"] = await self._was_accepted(member)
                        member["invocation_id"] = None
                        member["status"] = "pending"
            document["state"].pop("failed_by", None)
            document["status"] = "running"
            await self._advance(document, effects)
            tasks = {step["name"]: step.get("task") for step in document["definition"]["steps"]}
            for dispatch in effects.dispatches:
                self._scheduler.registry.resolve(tasks[dispatch.step_name])
            return True

        return await self._transition(workflow_id, change)

    # ------------------------------------------------------------------ #
    async def _require_kept_steps(self, workflow_id: str, step_state: dict[str, Any]) -> None:
        """Refuse a retry whose steps would silently get ``None`` for a deleted result."""
        for name, info in step_state.items():
            if info["status"] != "succeeded":
                continue
            for slot in info.get("fanout") or (info,):
                invocation_id = slot.get("invocation_id")
                if (
                    invocation_id
                    and await self._scheduler.persistence.get_invocation(invocation_id) is None
                ):
                    raise ConfigurationError(
                        f"cannot retry workflow {workflow_id}: its finished step {name!r} was "
                        "deleted (retention_days)",
                        hint="start the workflow again",
                        context={"workflow_id": workflow_id, "step": name},
                    )

    async def _was_accepted(self, slot: dict[str, Any]) -> bool:
        """Whether this step or map member was ever really enqueued."""
        if slot.get("accepted"):
            return True
        invocation_id = slot.get("invocation_id")
        if not invocation_id:
            return False
        if slot.get("reserved_at") is None:
            return True  # its invocation was seen
        return await self._scheduler.persistence.get_invocation(invocation_id) is not None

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
        self, document: dict[str, Any], effects: _Effects
    ) -> None:
        steps = document["definition"]["steps"]
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
        for step in steps:
            info = step_state[step["name"]]
            previous = info["status"]
            invocation_id = info.get("invocation_id")
            if not invocation_id or info["status"] in _TERMINAL_STEP_STATUSES:
                # Map steps: aggregate fanout members.
                if info.get("fanout") and info["status"] != "succeeded":
                    await self._sync_fanout(document, step, info, effects)
                self._step_transition(document, step, info, previous, effects)
                continue
            invocation = await self._scheduler.persistence.get_invocation(invocation_id)
            if invocation is None:
                effects.check_reservation(document, _Dispatch("step", step["name"]))
                continue
            info.pop("reserved_at", None)
            info["status"] = _map_status(invocation.status)
            if invocation.last_error:
                info["error"] = invocation.last_error
            if info.get("fanout"):
                await self._sync_fanout(document, step, info, effects)
            self._step_transition(document, step, info, previous, effects)

    async def _sync_fanout(
        self,
        document: dict[str, Any],
        step: dict[str, Any],
        info: dict[str, Any],
        effects: _Effects,
    ) -> None:
        members = info.get("fanout") or []
        for index, member in enumerate(members):
            member_id = member.get("invocation_id")
            if not member_id or member["status"] in _TERMINAL_STEP_STATUSES:
                continue
            invocation = await self._scheduler.persistence.get_invocation(member_id)
            if invocation is None:
                effects.check_reservation(document, _Dispatch("member", step["name"], index))
                continue
            member.pop("reserved_at", None)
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

    def _settle_empty_maps(self, document: dict[str, Any], effects: _Effects) -> None:
        """Succeed ready map steps without items: no invocation will ever do it."""
        steps = document["definition"]["steps"]
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
        settled = True
        while settled:  # one empty map can make another one ready
            settled = False
            for step in steps:
                info = step_state[step["name"]]
                if (
                    step.get("map_over") != []
                    or info["status"] != "pending"
                    or (step.get("wait_for_event") and "event_payload" not in info)
                    or not self._deps_satisfied(step, step_state)
                ):
                    continue
                info["status"] = "succeeded"
                self._step_transition(document, step, info, "pending", effects)
                settled = True

    def _reserve_ready(self, document: dict[str, Any], effects: _Effects) -> None:
        """Reserve an invocation for every ready step and map member."""
        step_state = document["state"]["steps"]
        for step in document["definition"]["steps"]:
            name = step["name"]
            info = step_state[name]
            if info["status"] != "pending" or info.get("invocation_id"):
                continue
            if not self._deps_satisfied(step, step_state):
                continue
            invocation_id = ""
            if step.get("map_over") is not None:
                # Fan-out (PRD 6.2 Map): one invocation per item.
                for index, member in enumerate(info.get("fanout") or ()):
                    if member["status"] == "pending" or not member.get("invocation_id"):
                        effects.reserve(document, _Dispatch("member", name, index))
                info["status"] = "running"
            else:
                invocation_id = effects.reserve(document, _Dispatch("step", name))
            effects.events.append(
                WorkflowStepStarted(
                    workflow_id=document.get("id") or "",
                    step_name=name,
                    task_name=step.get("task") or "",
                    invocation_id=invocation_id,
                )
            )

    async def _dispatch(
        self, workflow_id: str, document: dict[str, Any], dispatch: _Dispatch
    ) -> str:
        """Enqueue one reserved invocation; returns the id that will run."""
        step = next(s for s in document["definition"]["steps"] if s["name"] == dispatch.step_name)
        slot = dispatch.slot(document)
        invoke_kwargs: dict[str, Any] = {"workflow_id": workflow_id}
        if dispatch.kind == "compensation":
            task = slot["task"]
            args: list[Any] = []
            kwargs = dict(step.get("compensation_kwargs") or {})
            kwargs.pop("workflow_id", None)
        else:
            task = step["task"]
            args = list(step.get("args") or ())
            kwargs = dict(step.get("kwargs") or {})
            if step.get("queue"):
                invoke_kwargs["queue"] = step["queue"]
            if step.get("timeout") is not None:
                invoke_kwargs["timeout"] = step["timeout"]
            if dispatch.kind == "member":
                args = args or [slot["item"]]
            else:
                parent_args, invoke_kwargs["parent_task_id"] = await self._parent_args(document, step)
                if "event_payload" in slot:  # the event it waited for comes first
                    payload = slot["event_payload"]
                    parent_args = [] if payload is None else [payload]
                args = args or parent_args
        options = {**(kwargs.pop("options", None) or {}), "invocation_id": slot["invocation_id"]}
        if dispatch.kind == "compensation" or slot.get("accepted"):
            options[ACCEPTED_WORK] = True
        handle = await self._scheduler.enqueue(
            task, *args, options=options, **kwargs, **invoke_kwargs
        )
        return str(handle.id)

    async def _parent_args(
        self, document: dict[str, Any], step: dict[str, Any]
    ) -> tuple[list[Any], str | None]:
        """Arguments of a step that declares none, and its parent task id.

        Documented chaining rule (PRD 13.1): the previous successful step's
        return value; a join (multiple dependencies) receives the ordered list
        of all parent results; an entry step receives the workflow inputs.
        """
        if not step.get("depends_on"):
            return list(document["definition"].get("inputs") or []), None
        step_state = document["state"]["steps"]
        parents = [
            step_state[dep]
            for dep in step["depends_on"]
            if step_state[dep]["status"] == "succeeded"
        ]
        parent_ids = [p["invocation_id"] for p in parents if p.get("invocation_id")]
        parent_id = parent_ids[-1] if parent_ids else None
        if step.get("args"):
            return [], parent_id
        results = [await self._step_result(parent) for parent in parents]
        if len(results) != 1:
            return [results], parent_id
        return ([] if results[0] is None else results), parent_id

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

    def _skip_unsatisfiable_steps(self, document: dict[str, Any], effects: _Effects) -> None:
        """Mark steps whose dependencies are terminal but unsatisfied as skipped."""
        steps = document["definition"]["steps"]
        step_state: dict[str, dict[str, Any]] = document["state"]["steps"]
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
                    effects.events.append(
                        WorkflowStepSkipped(
                            workflow_id=document.get("id") or "", step_name=step["name"]
                        )
                    )

    def _maybe_complete(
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

    def _step_transition(
        self,
        document: dict[str, Any],
        step: dict[str, Any],
        info: dict[str, Any],
        previous: str,
        effects: _Effects,
    ) -> None:
        """Record the lifecycle event for a step whose status changed."""
        current = info["status"]
        if current == previous:
            return
        workflow_id = document.get("id") or ""
        name = step["name"]
        invocation_id = info.get("invocation_id")
        if current == "succeeded":
            effects.events.append(
                WorkflowStepSucceeded(
                    workflow_id=workflow_id, step_name=name, invocation_id=invocation_id
                )
            )
        elif current == "failed":
            effects.events.append(
                WorkflowStepFailed(
                    workflow_id=workflow_id,
                    step_name=name,
                    invocation_id=invocation_id,
                    error=info.get("error") or "",
                )
            )
        elif current == "skipped":
            effects.events.append(WorkflowStepSkipped(workflow_id=workflow_id, step_name=name))
        elif current == "cancelled":
            effects.events.append(WorkflowStepCancelled(workflow_id=workflow_id, step_name=name))


def _resumed_after(document: dict[str, Any], since: datetime) -> bool:
    """Whether a running workflow was still suspended at *since*."""
    resumed_at = (document.get("state") or {}).get("resumed_at")
    return (
        document.get("status") == "running"
        and resumed_at is not None
        and datetime.fromisoformat(resumed_at) >= since
    )


def _concerns(document: dict[str, Any], event_type: str, now: datetime) -> bool:
    """Whether delivering an event can change this workflow."""
    if document.get("status") != "suspended" and not _resumed_after(document, now):
        return False
    if any(
        step.get("wait_for_event") == event_type for step in document["definition"].get("steps", ())
    ):
        return True
    return any(  # an overdue wait_timeout is applied on this occasion
        info.get("status") == "waiting"
        and "wait_deadline" in info
        and datetime.fromisoformat(info["wait_deadline"]) <= now
        for info in document["state"].get("steps", {}).values()
    )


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


# What a workflow document may show: its structure, statuses, ids and errors.
# Anything else, including fields added later, can hold task arguments.
_SHOWN_DOCUMENT = frozenset({"id", "status", "revision"})
_SHOWN_DEFINITION = frozenset({"name", "version", "description"})
_SHOWN_SPEC = frozenset(
    {
        "name",
        "task",
        "depends_on",
        "on_failure",
        "condition",
        "queue",
        "timeout",
        "compensation",
        "wait_for_event",
        "wait_timeout",
    }
)
_SHOWN_STATE = frozenset(
    {"failed_by", "compensation_order", "compensated", "waiting_on", "resumed_at"}
)
_SHOWN_INFO = frozenset(
    {
        "name",
        "task",
        "status",
        "invocation_id",
        "error",
        "accepted",
        "reserved_at",
        "wait_event",
        "wait_started_at",
        "wait_deadline",
    }
)


def shown_document(
    document: dict[str, Any], find_task: Callable[[str], TaskDefinition | None]
) -> dict[str, Any]:
    """A copy of a workflow document that is safe for showing.

    Arguments of steps and compensations follow ``redact_arguments``. Workflow
    inputs, mapped items and event payloads are always hidden: nothing declares
    which of them are sensitive.
    """
    definition = document.get("definition") or {}
    state = document.get("state") or {}

    def shown_step(step: dict[str, Any]) -> dict[str, Any]:
        shown = _shown(step, _SHOWN_SPEC)
        task = find_task(step.get("task") or "")
        shown["args"], shown["kwargs"] = redact_arguments(
            task, step.get("args") or (), step.get("kwargs") or {}
        )
        undo = find_task(step.get("compensation") or "")
        shown["compensation_kwargs"] = redact_arguments(
            undo, (), step.get("compensation_kwargs") or {}
        )[1]
        return shown

    def shown_info(info: dict[str, Any]) -> dict[str, Any]:
        shown = _shown(info, _SHOWN_INFO)
        if info.get("fanout"):
            shown["fanout"] = [_shown(member, _SHOWN_INFO) for member in info["fanout"]]
        if info.get("compensation"):
            shown["compensation"] = _shown(info["compensation"], _SHOWN_INFO)
        return shown

    return {
        **_shown(document, _SHOWN_DOCUMENT),
        "definition": {
            **_shown(definition, _SHOWN_DEFINITION),
            "steps": [shown_step(step) for step in definition.get("steps") or ()],
        },
        "state": {
            **_shown(state, _SHOWN_STATE),
            "steps": {name: shown_info(info) for name, info in (state.get("steps") or {}).items()},
        },
    }


def _shown(fields: dict[str, Any], visible: frozenset[str]) -> dict[str, Any]:
    """*fields* with the values of all but the *visible* ones hidden."""
    return {key: value if key in visible else _hidden(value) for key, value in fields.items()}


def _hidden(value: Any) -> Any:
    """``***``; for a list one per item, so that their number stays visible."""
    if value is None:
        return None
    return [REDACTED] * len(value) if isinstance(value, list) else REDACTED
