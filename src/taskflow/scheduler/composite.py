"""Composite triggers: AND/OR combinations of member triggers (PRD 4.4).

Temporal semantics are explicit and narrow — no ambiguous combinations:

* **OR** — the composite fires at the earliest fire of any member.
* **AND** — the composite fires at instants where *every* member fires
  simultaneously. Members must support a deterministic ``fires_at(t)``
  predicate; triggers with random dispatch offsets (jittered intervals) cannot
  participate in AND and raise ``ValueError`` at construction.
* **Exhausted members** — a member with no more fires ends an AND; an OR
  continues with the others and ends when none is left.
* **Exclusion (NOT)** — an optional ``exclude`` list: candidate fires that
  coincide with any excluded trigger's fire are skipped. Works with both OR
  and AND; documented as "skip instants matched by these triggers". A search
  that meets too many excluded fires in a row raises ``ValueError``.

All members use the common ``next_fire_time(*, after, anchor, last_fire)``
convention, so composites compose recursively and serialize via
``trigger_to_spec``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from taskflow._utils import to_utc
from taskflow.exceptions import TaskflowError
from taskflow.scheduler.cron import CronTrigger

__all__ = ["CompositeTrigger"]

_MAX_ITERATIONS = 10_000
_EPSILON = 1e-6


def _same_instant(a: datetime, b: datetime) -> bool:
    return abs(to_utc(a).timestamp() - to_utc(b).timestamp()) < _EPSILON


@dataclass(frozen=True, slots=True)
class CompositeTrigger:
    """Combine member triggers with ``operator`` ("or" | "and").

    Example::

        CompositeTrigger(
            operator="or",
            triggers=[CronTrigger("0 9 * * 1-5"), CronTrigger("0 12 * * 6")],
        )
    """

    operator: str  # "or" | "and"
    triggers: tuple[Any, ...]
    exclude: tuple[Any, ...] = field(default=())

    def __post_init__(self) -> None:
        if self.operator not in ("or", "and"):
            raise ValueError(f"composite operator must be 'or' or 'and', got {self.operator!r}")
        if not self.triggers:
            raise ValueError("composite trigger requires at least one member trigger")
        if self.operator == "and":
            for member in self.triggers:
                jitter = getattr(member, "jitter", 0.0)
                if jitter:
                    raise ValueError(
                        "AND composite triggers cannot contain jittered interval members: "
                        "jittered fire instants are not deterministic"
                    )
        for member in (*self.triggers, *self.exclude):
            if not hasattr(member, "next_fire_time"):
                raise ValueError(f"composite member {member!r} is not a trigger")

    # ------------------------------------------------------------------ #
    def next_fire_time(
        self,
        *,
        after: datetime,
        anchor: datetime | None = None,
        last_fire: datetime | None = None,
    ) -> datetime | None:
        after = to_utc(after)
        candidates = (
            self._next_or(after, anchor, last_fire)
            if self.operator == "or"
            else self._next_and(after, anchor, last_fire)
        )
        if candidates is None:
            return None
        return self._apply_exclusions(candidates, after, anchor, last_fire)

    def _next_or(
        self, after: datetime, anchor: datetime | None, last_fire: datetime | None
    ) -> datetime | None:
        best: datetime | None = None
        for member in self.triggers:
            nxt = member.next_fire_time(after=after, anchor=anchor, last_fire=last_fire)
            if nxt is None:
                continue
            if best is None or to_utc(nxt) < to_utc(best):
                best = to_utc(nxt)
        return best

    def _next_and(
        self, after: datetime, anchor: datetime | None, last_fire: datetime | None
    ) -> datetime | None:
        # Advance a candidate instant until every member fires at it.
        candidate: datetime | None = None
        for _ in range(_MAX_ITERATIONS):
            step: datetime | None = None
            for member in self.triggers:
                nxt = member.next_fire_time(
                    after=candidate or after, anchor=anchor, last_fire=last_fire
                )
                if nxt is None:
                    return None  # one exhausted member ends the whole AND
                step = to_utc(nxt) if step is None else max(step, to_utc(nxt))
            if step is None:
                return None
            if all(self._member_fires_at(member, step, anchor, last_fire) for member in self.triggers):
                return step
            candidate = step
        # Pathological non-intersecting members: treat as exhausted.
        return None

    def _apply_exclusions(
        self,
        candidate: datetime,
        after: datetime,
        anchor: datetime | None,
        last_fire: datetime | None,
    ) -> datetime | None:
        if not self.exclude:
            return candidate
        current = to_utc(candidate)
        whole_minutes = (any if self.operator == "and" else all)(
            isinstance(member, CronTrigger) and member.whole_minutes for member in self.triggers
        )
        for _ in range(_MAX_ITERATIONS):
            blocking = [
                ex for ex in self.exclude if self._member_fires_at(ex, current, anchor, last_fire)
            ]
            if not blocking:
                return current
            search_from = current
            if whole_minutes:
                # Every candidate up to there is excluded: skip them together.
                for ex in blocking:
                    until = ex.every_minute_until(current) if isinstance(ex, CronTrigger) else None
                    if until is not None:
                        search_from = max(search_from, until - timedelta(microseconds=1))
            if self.operator == "or":
                nxt = self._next_or(search_from, anchor, last_fire)
            else:
                nxt = self._next_and(search_from, anchor, last_fire)
            if nxt is None or (not _same_instant(nxt, current) and to_utc(nxt) <= to_utc(current)):
                return None
            current = to_utc(nxt)
        # Not None, which would mean that no fire is left.
        raise ValueError(
            f"composite trigger: gave up looking for a fire after {_MAX_ITERATIONS} excluded "
            f"ones, at {current.isoformat()}"
        )

    # ------------------------------------------------------------------ #
    def _member_fires_at(
        self, member: Any, moment: datetime, anchor: datetime | None, last_fire: datetime | None
    ) -> bool:
        fires_at = getattr(member, "fires_at", None)
        if fires_at is not None:
            return bool(fires_at(to_utc(moment), anchor=anchor))
        # Generic fallback: reconstruct whether the member's next fire after
        # the previous instant equals *moment* (works for grid-like triggers).
        probe = to_utc(moment) - timedelta(seconds=_EPSILON * 2)
        nxt = member.next_fire_time(after=probe, anchor=anchor, last_fire=last_fire)
        return nxt is not None and _same_instant(nxt, moment)

    def fires_at(self, moment: datetime, *, anchor: datetime | None = None) -> bool:
        """Whether the composite fires at *moment*, exclusions included."""
        if any(self._member_fires_at(member, moment, anchor, None) for member in self.exclude):
            return False
        checks = [
            self._member_fires_at(member, moment, anchor, None) for member in self.triggers
        ]
        return all(checks) if self.operator == "and" else any(checks)

    def __repr__(self) -> str:
        return (
            f"CompositeTrigger(operator={self.operator!r}, "
            f"members={len(self.triggers)}, excluded={len(self.exclude)})"
        )


def composite_to_spec(trigger: CompositeTrigger) -> dict[str, Any]:
    """Serialize a composite trigger (recursive via ``trigger_to_spec``)."""
    from taskflow.scheduler.triggers import trigger_to_spec

    return {
        "type": "composite",
        "operator": trigger.operator,
        "triggers": [trigger_to_spec(member) for member in trigger.triggers],
        "exclude": [trigger_to_spec(member) for member in trigger.exclude],
    }


def spec_stored_by_0_3(trigger: Any) -> dict[str, Any]:
    """The spec that 0.3.0 stored for *trigger*, a composite or one of its members.

    It kept a member's timezone only when that was a name. A ``ZoneInfo`` was
    dropped, and the member ran in UTC.
    """
    from taskflow.scheduler.triggers import trigger_to_spec

    spec = trigger_to_spec(trigger)
    if isinstance(trigger, CompositeTrigger):
        spec["triggers"] = [spec_stored_by_0_3(member) for member in trigger.triggers]
        spec["exclude"] = [spec_stored_by_0_3(member) for member in trigger.exclude]
    elif "timezone" in spec and not isinstance(getattr(trigger, "timezone", None), str):
        spec["timezone"] = "UTC"
    return spec


def composite_from_spec(spec: dict[str, Any]) -> CompositeTrigger:
    """Rebuild a composite trigger from its serialized form."""
    from taskflow.scheduler.triggers import build_trigger

    operator = spec.get("operator", "or")
    members = tuple(build_trigger(member) for member in spec.get("triggers", ()))
    exclude = tuple(build_trigger(member) for member in spec.get("exclude", ()))
    try:
        return CompositeTrigger(operator=operator, triggers=members, exclude=exclude)
    except (ValueError, TaskflowError) as exc:
        raise ValueError(f"invalid composite trigger spec: {exc}") from exc


def is_aligned_moment(moment_ts: float, slot: float) -> bool:
    """Shared epsilon-aligned grid membership check (used by tests)."""
    return abs(moment_ts / slot - round(moment_ts / slot)) * slot < 1e-6 * max(slot, 1.0)


_ = math  # retained import for potential numeric helpers; no runtime effect
