"""Match ``@schedule()`` declarations with the schedules already in the store.

A declaration is code; its schedule is a stored record that outlives the
process. Each record made from a declaration carries a small marker in its
``options`` with the declaration's identity (task name plus ``key=``, or its
position on the task) and the values last applied from code. On start the
scheduler compares the two and creates, updates or keeps the record.

This module only decides; ``Scheduler`` performs the writes, each of them an
atomic compare-and-save, and plans again when one is refused.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from taskflow._utils import to_utc
from taskflow.core.states import ScheduleStatus
from taskflow.persistence.models import ScheduleRecord
from taskflow.scheduler.triggers import OnceTrigger, build_trigger

__all__ = ["MARKER", "Declaration", "Plan", "apply_declaration", "plan_declarations"]

#: Key in ``ScheduleRecord.options`` that marks a schedule made from code.
MARKER = "taskflow_declaration"

#: Record fields a declaration controls.
_FIELDS = (
    "trigger",
    "timezone",
    "misfire_policy",
    "queue",
    "priority",
    "max_runs",
    "start_at",
    "end_at",
    "correlation_id",
    "tenant",
    "overlap_policy",
    "tags",
    "description",
    "options",
)
_TIMING_FIELDS = frozenset({"trigger", "timezone", "start_at"})


@dataclass(slots=True)
class Declaration:
    """One ``@schedule()`` on one task, resolved against the configuration."""

    key: str | None
    slot: int
    record: ScheduleRecord  # what a fresh schedule would look like
    #: The trigger 0.3.0 stored for it, if that differs: ``ZoneInfo`` members in UTC.
    trigger_of_0_3: dict[str, Any] | None = None
    content: dict[str, Any] = field(init=False)
    #: ``content`` with that trigger.
    content_of_0_3: dict[str, Any] | None = field(init=False, default=None)

    def __post_init__(self) -> None:
        self.content = record_content(self.record)
        if self.trigger_of_0_3 is not None:
            old = record_content(replace(self.record, trigger=self.trigger_of_0_3))
            if old != self.content:
                self.content_of_0_3 = old

    def triggers(self) -> list[dict[str, Any]]:
        """The stored triggers that may belong to this declaration."""
        old = self.content_of_0_3
        return [self.content["trigger"], *([old["trigger"]] if old is not None else [])]

    def marker(self) -> dict[str, Any]:
        return {"key": self.key, "slot": self.slot, "applied": self.content}

    def new_record(self, taken: set[str]) -> ScheduleRecord:
        """A record whose id every scheduler derives alike, so that only one
        of several concurrent inserts can succeed."""
        generation = 0
        while (schedule_id := self._id(generation)) in taken:
            generation += 1
        options = {**self.record.options, MARKER: self.marker()}
        return replace(self.record, id=schedule_id, options=options)

    def _id(self, generation: int) -> str:
        identity = ["key", self.key] if self.key is not None else ["slot", self.slot]
        seed = json.dumps([self.record.task_name, *identity, generation])
        return f"sch_{hashlib.sha256(seed.encode()).hexdigest()[:32]}"


@dataclass(slots=True)
class Plan:
    """What to do with the declarations of one task."""

    matched: list[tuple[Declaration, ScheduleRecord]] = field(default_factory=list)
    adopted: list[tuple[Declaration, ScheduleRecord]] = field(default_factory=list)
    missing: list[Declaration] = field(default_factory=list)
    #: Not created, because unmarked schedules may already be this declaration.
    held: list[tuple[Declaration, list[ScheduleRecord]]] = field(default_factory=list)
    #: Has its schedule, but unmarked schedules that look like it exist too.
    copies: list[tuple[Declaration, list[ScheduleRecord]]] = field(default_factory=list)
    #: Made from a declaration that no longer exists.
    removed: list[ScheduleRecord] = field(default_factory=list)

    def is_guess(self, held: Declaration) -> bool:
        """Whether *held* waits for schedules that 0.3.0 may have stored for it."""
        old = held.content_of_0_3
        return old is not None and any(
            record_content(record)["trigger"] == old["trigger"]
            for declaration, records in self.held
            if declaration is held
            for record in records
        )

    def is_shared(self, held: Declaration) -> bool:
        """Whether another held declaration waits for one of the same schedules."""
        ids = [{record.id for record in records} for d, records in self.held if d is held]
        return any(
            other & {record.id for record in records}
            for other in ids
            for declaration, records in self.held
            if declaration is not held
        )


def record_content(record: ScheduleRecord) -> dict[str, Any]:
    """The declared part of *record* in the form it has after a JSON round trip."""
    content = {name: getattr(record, name) for name in _FIELDS}
    for name in ("start_at", "end_at"):
        if content[name] is not None:
            # Stores keep epoch floats, which do not preserve every microsecond.
            content[name] = to_utc(content[name]).isoformat(timespec="milliseconds")
    for name in ("correlation_id", "tenant", "description"):
        content[name] = content[name] or None
    content["options"] = {k: v for k, v in (record.options or {}).items() if k != MARKER}
    normalized: dict[str, Any] = json.loads(json.dumps(content, default=str))
    return normalized


def marker_of(record: ScheduleRecord) -> dict[str, Any] | None:
    marker = (record.options or {}).get(MARKER)
    return marker if isinstance(marker, dict) else None


def plan_declarations(
    declarations: Sequence[Declaration], records: Sequence[ScheduleRecord]
) -> Plan:
    """Pair the declarations of one task with that task's stored schedules.

    Marked records are matched by key, then by identical content (which
    survives reordering), then by position, and finally when only one
    declaration and one record are left. Every step depends only on code and
    store, so schedulers starting together reach the same plan.
    """
    plan = Plan()
    ordered = sorted(records, key=lambda r: (r.created_at is None, r.created_at or 0, r.id))
    free = [(r, m) for r in ordered if (m := marker_of(r)) is not None]
    open_declarations = list(declarations)
    declared_keys = {d.key for d in declarations if d.key is not None}

    def match(accept: Callable[[Declaration, dict[str, Any]], bool]) -> None:
        for declaration in list(open_declarations):
            for pair in free:
                if accept(declaration, pair[1]):
                    plan.matched.append((declaration, pair[0]))
                    open_declarations.remove(declaration)
                    free.remove(pair)
                    break

    def positional(declaration: Declaration, marker: dict[str, Any]) -> bool:
        return declaration.key is None and marker.get("key") is None and not marker.get("removed")

    match(lambda d, m: d.key is not None and m.get("key") == d.key)
    match(lambda d, m: m.get("applied") == d.content and m.get("key") not in declared_keys)
    match(lambda d, m: positional(d, m) and m.get("slot") == d.slot)
    if (
        sum(d.key is None for d in open_declarations) == 1
        and sum(m.get("key") is None and not m.get("removed") for _, m in free) == 1
    ):
        match(positional)
    plan.removed = [record for record, _ in free]

    _plan_unmarked(plan, open_declarations, [r for r in ordered if marker_of(r) is None])
    return plan


def _plan_unmarked(
    plan: Plan, open_declarations: list[Declaration], unmarked: list[ScheduleRecord]
) -> None:
    """Deal with schedules that earlier versions, or people, created."""
    # A declaration never has arguments, and one-shot calls link an invocation.
    candidates = [
        r
        for r in unmarked
        if not r.args and not r.kwargs and "invocation_id" not in (r.options or {})
    ]
    contents = {r.id: record_content(r) for r in candidates}

    def finished(record: ScheduleRecord) -> bool:
        return record.status is ScheduleStatus.COMPLETED

    unresolved: list[tuple[Declaration, list[ScheduleRecord]]] = []
    for declaration in open_declarations:
        same = [r for r in candidates if contents[r.id] == declaration.content]
        choice = [r for r in same if not finished(r)] or same
        if len(choice) == 1:
            plan.adopted.append((declaration, choice[0]))
            candidates.remove(choice[0])
        else:
            unresolved.append((declaration, same))

    # 0.3.0 stored different declarations alike, so its form of a trigger names
    # one only if no other declaration of the task could have the same.
    everything = [*(d for d, _ in (*plan.matched, *plan.adopted)), *(d for d, _ in unresolved)]
    still_unresolved: list[tuple[Declaration, list[ScheduleRecord]]] = []
    for declaration, same in unresolved:
        still_unresolved.append((declaration, same))
        old = declaration.content_of_0_3
        if old is None or same:
            continue
        if any(old["trigger"] in d.triggers() for d in everything if d is not declaration):
            continue
        same = [r for r in candidates if contents[r.id] == old]
        choice = [r for r in same if not finished(r)] or same
        still_unresolved.pop()
        if len(choice) == 1:
            plan.adopted.append((declaration, choice[0]))
            candidates.remove(choice[0])
        else:
            still_unresolved.append((declaration, same))
    unresolved = still_unresolved

    settled = [d.content["trigger"] for d, _ in (*plan.matched, *plan.adopted)]

    def lookalikes(declaration: Declaration) -> list[ScheduleRecord]:
        triggers = declaration.triggers()
        if any(declaration is d for d, _ in unresolved):
            # A schedule in UTC beside a declaration that is UTC and has its own
            # schedule was not made for this one; that one reports it.
            triggers = [t for t in triggers if t == triggers[0] or t not in settled]
        return [
            r for r in candidates if not finished(r) and contents[r.id]["trigger"] in triggers
        ]

    for declaration, same in unresolved:
        if possible := (lookalikes(declaration) or same):
            plan.held.append((declaration, possible))
        else:
            plan.missing.append(declaration)
    for declaration, _ in (*plan.matched, *plan.adopted):
        if possible := lookalikes(declaration):
            plan.copies.append((declaration, possible))


def apply_declaration(
    declaration: Declaration, record: ScheduleRecord, *, now: datetime
) -> tuple[ScheduleRecord, list[str]] | None:
    """*record* brought up to date, with the names of the changed fields.

    ``None`` means that nothing has to be written. Only fields whose declared
    value changed since it was last applied are touched: status, run count,
    next fire and an operator's edits to other fields stay as they are.
    """
    marker = marker_of(record)
    if marker == declaration.marker():
        return None
    applied = (marker or {}).get("applied", declaration.content)
    old = declaration.content_of_0_3
    if marker is None and old is not None and record_content(record) == old:
        applied = old
    # A field unknown to the version that wrote the marker counts as unchanged.
    changed = [
        name for name in _FIELDS if name in applied and applied[name] != declaration.content[name]
    ]
    before = record_content(record)
    wanted = declaration.record
    options = {k: v for k, v in (record.options or {}).items() if k != MARKER}
    if "options" in changed:
        options = {k: v for k, v in options.items() if k not in applied["options"]}
        options.update(wanted.options)
    options[MARKER] = declaration.marker()
    updated = replace(
        record,
        **{name: getattr(wanted, name) for name in changed if name != "options"},
        options=options,
    )
    retimed = any(
        name in _TIMING_FIELDS and before[name] != declaration.content[name] for name in changed
    )
    revivable = bool(changed) and _ran_out(record)
    if not (retimed or revivable):
        return updated, changed

    anchor = to_utc(updated.start_at or updated.created_at or now)
    trigger = build_trigger(updated.trigger, default_timezone=updated.timezone)
    upcoming = trigger.next_fire_time(
        after=max(to_utc(now), to_utc(updated.start_at or now)),
        anchor=anchor,
        last_fire=updated.last_run_at,
    )
    overdue = record.next_run_at is not None and to_utc(record.next_run_at) <= to_utc(now)
    if upcoming is None and isinstance(trigger, OnceTrigger) and overdue and not record.last_run_at:
        upcoming = to_utc(trigger.run_at)  # its only run came due while no scheduler ran
    if retimed:
        updated.next_run_at = upcoming
    if (
        revivable
        and upcoming is not None
        and (updated.max_runs is None or updated.run_count < updated.max_runs)
        and (updated.end_at is None or to_utc(upcoming) <= to_utc(updated.end_at))
    ):
        updated.status = ScheduleStatus.ACTIVE
        updated.next_run_at = upcoming
    return updated, changed


def _ran_out(record: ScheduleRecord) -> bool:
    """Whether the schedule completed by itself, not because it was cancelled."""
    if record.status is not ScheduleStatus.COMPLETED:
        return False
    if record.max_runs is not None and record.run_count >= record.max_runs:
        return True
    if record.trigger.get("type") == "once":
        return record.last_run_at is not None
    return (
        record.end_at is not None
        and record.next_run_at is not None
        and to_utc(record.next_run_at) > to_utc(record.end_at)
    )
