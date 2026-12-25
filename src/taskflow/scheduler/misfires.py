"""Misfire handling: explicit policies for executions missed while the
scheduler was unavailable.

Given a trigger, the last processed fire and the current time, this module
computes *which* due fire(s) to execute now and what the next future fire is.
Policies (PRD 6.6):

* ``skip``        — drop missed executions, jump to the next future fire.
* ``fire_once``   — coalesce everything missed into a single execution now.
* ``fire_latest`` — execute only the most recent missed fire.
* ``fire_all``    — execute every fire owed since the persisted due time,
  bounded by a catch-up limit: the *latest* ``catchup_limit`` fires are kept so
  systems catch forward, older ones are dropped for good and counted as
  skipped.

For the other policies, a fire whose lateness is within the *grace window* is
treated as normal operation (scheduler merely late between ticks), not as a
misfire. ``fire_all`` executes the same fires either way.

A schedule that has never run has no last fire to scan from. Its persisted due
time (``first_due``) is then the oldest fire it owes, however late it is seen.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Protocol

from taskflow._utils import to_utc
from taskflow.scheduler.interval import IntervalTrigger

__all__ = ["MisfireDecision", "MisfirePolicy", "resolve_misfires"]

_MAX_SCAN = 200_000
# Backends store due times as float epochs, so a persisted fire can come back
# a microsecond off the trigger's grid. Closer fires are the same fire.
_SAME_FIRE = timedelta(milliseconds=1)


class MisfirePolicy(str, Enum):
    SKIP = "skip"
    FIRE_ONCE = "fire_once"
    FIRE_LATEST = "fire_latest"
    FIRE_ALL = "fire_all"


@dataclass(frozen=True, slots=True)
class MisfireDecision:
    fire_times: list[datetime] = field(default_factory=list)
    next_after: datetime | None = None
    skipped_count: int = 0
    # Why ``next_after`` could not be computed; the fires are owed all the same.
    error: Exception | None = None


class TriggerLike(Protocol):
    def next_fire_time(
        self, *, after: datetime, anchor: datetime | None = None, last_fire: datetime | None = None
    ) -> datetime | None: ...


def resolve_misfires(
    trigger: Any,
    *,
    last_run: datetime | None,
    now: datetime,
    grace_seconds: float,
    policy: MisfirePolicy | str,
    catchup_limit: int,
    anchor: datetime | None = None,
    first_due: datetime | None = None,
    end_at: datetime | None = None,
) -> MisfireDecision:
    """Resolve the fires to dispatch for a schedule evaluated at *now*.

    ``first_due`` is the schedule's persisted due time, ignored while it is in
    the future. It bounds the scan when ``last_run`` is ``None``, and always for
    ``fire_all``: fires before it are not owed (e.g. the schedule was paused).
    It also does for jittered triggers, whose fires cannot be computed again.
    Fires after ``end_at`` are never owed, under any policy.
    """
    now = to_utc(now)
    policy = MisfirePolicy(policy)
    anchor = to_utc(anchor) if anchor is not None else None
    effective_last_run = to_utc(last_run) if last_run is not None else None

    catch_up = policy is MisfirePolicy.FIRE_ALL
    until = min(now, to_utc(end_at)) if end_at is not None else now
    use_due = last_run is None or catch_up or _is_jittered(trigger)
    owed = to_utc(first_due) if first_due is not None and use_due else None
    if owed is not None and owed > now:
        owed = None
    scan_from = owed or effective_last_run

    if isinstance(trigger, IntervalTrigger) and trigger.fixed_rate and anchor is not None:
        since = scan_from or (now - timedelta(seconds=grace_seconds))
        due = trigger.fires_between(since, until, anchor=anchor, max_count=catchup_limit)
        total = trigger.count_between(since, until, anchor=anchor)
    else:
        due, total, failed = _scan_due(
            trigger, scan_from, until, anchor, limit=catchup_limit, last_fire=effective_last_run
        )
        if failed and not due and owed is None and first_due is not None:
            persisted = to_utc(first_due)
            if persisted <= until and (effective_last_run is None or persisted > effective_last_run):
                due, total = [persisted], 1
    if owed is not None:
        later = [fire for fire in due if to_utc(fire) - owed >= _SAME_FIRE]
        total -= len(due) - len(later)
        if owed <= until:
            later.insert(0, owed)
            total += 1
        due = later[-catchup_limit:]

    error: Exception | None = None
    next_future = None
    try:
        next_future = trigger.next_fire_time(
            after=now, anchor=anchor, last_fire=effective_last_run
        )
    except Exception as exc:  # must not lose the due fires
        error = exc

    if not due:
        return MisfireDecision(fire_times=[], next_after=next_future, error=error)

    if catch_up:
        return MisfireDecision(
            fire_times=due,
            next_after=next_future,
            skipped_count=total - len(due),
            error=error,
        )

    last_due = due[-1]
    lateness = (now - to_utc(last_due)).total_seconds()
    if lateness <= grace_seconds:
        return MisfireDecision(
            fire_times=[last_due],
            next_after=next_future
            or (
                None
                if error
                else trigger.next_fire_time(
                    after=to_utc(last_due), anchor=anchor, last_fire=to_utc(last_due)
                )
            ),
            error=error,
        )

    # Missed beyond the grace window -> apply the policy.
    if policy is MisfirePolicy.SKIP:
        return MisfireDecision(
            fire_times=[], next_after=next_future, skipped_count=len(due), error=error
        )
    if policy is MisfirePolicy.FIRE_ONCE:
        return MisfireDecision(
            fire_times=[now],
            next_after=next_future,
            skipped_count=max(0, len(due) - 1),
            error=error,
        )
    return MisfireDecision(  # FIRE_LATEST
        fire_times=[last_due],
        next_after=next_future,
        skipped_count=max(0, len(due) - 1),
        error=error,
    )


def _is_jittered(trigger: Any) -> bool:
    """Whether *trigger*, or a member of a composite, shifts its fires at random."""
    return bool(getattr(trigger, "jitter", 0.0)) or any(
        _is_jittered(member) for member in getattr(trigger, "triggers", ())
    )


def _scan_due(
    trigger: Any,
    since: datetime | None,
    now: datetime,
    anchor: datetime | None,
    *,
    limit: int,
    last_fire: datetime | None,
) -> tuple[list[datetime], int, bool]:
    """The latest *limit* due fires in ``(since, now]`` and how many there were.

    The last value tells whether an error of the trigger cut the scan short.
    """
    start = since or (now - timedelta(seconds=1.0))
    fires: list[datetime] = []
    total = 0
    cursor = start
    for _ in range(_MAX_SCAN):
        try:
            nxt = trigger.next_fire_time(after=cursor, anchor=anchor, last_fire=last_fire)
        except Exception:  # must not lose the fires found so far
            return fires[-limit:], total, True
        if nxt is None:
            break
        nxt_utc = to_utc(nxt)
        if nxt_utc > now:
            break
        fires.append(nxt)
        total += 1
        cursor = nxt
        if len(fires) > limit * 4 and len(fires) > 1000:
            # very long downtime: keep only the most recent `limit` candidates
            fires = fires[-limit:]
    return fires[-limit:], total, False
