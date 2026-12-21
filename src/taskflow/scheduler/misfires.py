"""Misfire handling: explicit policies for executions missed while the
scheduler was unavailable.

Given a trigger, the last processed fire and the current time, this module
computes *which* due fire(s) to execute now and what the next future fire is.
Policies (PRD 6.6):

* ``skip``        — drop missed executions, jump to the next future fire.
* ``fire_once``   — coalesce everything missed into a single execution now.
* ``fire_latest`` — execute only the most recent missed fire.
* ``fire_all``    — execute every missed fire, bounded by a catch-up limit
  (the *latest* ``catchup_limit`` fires are kept so systems catch forward).

A fire whose lateness is within the *grace window* is treated as normal
operation (scheduler merely late between ticks), not as a misfire.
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
) -> MisfireDecision:
    """Resolve the fires to dispatch for a schedule evaluated at *now*."""
    now = to_utc(now)
    policy = MisfirePolicy(policy)
    anchor = to_utc(anchor) if anchor is not None else None
    effective_last_run = to_utc(last_run) if last_run is not None else None

    if isinstance(trigger, IntervalTrigger) and trigger.fixed_rate and anchor is not None:
        due = trigger.fires_between(
            effective_last_run or (now - timedelta(seconds=grace_seconds)),
            now,
            anchor=anchor,
            max_count=catchup_limit,
        )
    else:
        due = _scan_due(trigger, effective_last_run, now, anchor, limit=catchup_limit)

    next_future = trigger.next_fire_time(
        after=now, anchor=anchor, last_fire=effective_last_run
    )

    if not due:
        return MisfireDecision(fire_times=[], next_after=next_future)

    last_due = due[-1]
    lateness = (now - to_utc(last_due)).total_seconds()
    if lateness <= grace_seconds:
        return MisfireDecision(
            fire_times=[last_due],
            next_after=next_future or trigger.next_fire_time(
                after=to_utc(last_due), anchor=anchor, last_fire=to_utc(last_due)
            ),
        )

    # Missed beyond the grace window -> apply the policy.
    if policy is MisfirePolicy.SKIP:
        return MisfireDecision(fire_times=[], next_after=next_future, skipped_count=len(due))
    if policy is MisfirePolicy.FIRE_ONCE:
        return MisfireDecision(
            fire_times=[now], next_after=next_future, skipped_count=max(0, len(due) - 1)
        )
    if policy is MisfirePolicy.FIRE_LATEST:
        return MisfireDecision(
            fire_times=[last_due], next_after=next_future, skipped_count=max(0, len(due) - 1)
        )
    # FIRE_ALL — already bounded to the latest ``catchup_limit`` fires.
    return MisfireDecision(
        fire_times=due,
        next_after=next_future,
        skipped_count=0,
    )


def _scan_due(
    trigger: Any,
    last_run: datetime | None,
    now: datetime,
    anchor: datetime | None,
    *,
    limit: int,
) -> list[datetime]:
    """Collect due fires in ``(last_run, now]``, keeping the latest *limit*."""
    start = last_run or (now - timedelta(seconds=1.0))
    fires: list[datetime] = []
    cursor = start
    for _ in range(_MAX_SCAN):
        nxt = trigger.next_fire_time(after=cursor, anchor=anchor, last_fire=last_run)
        if nxt is None:
            break
        nxt_utc = to_utc(nxt)
        if nxt_utc > now:
            break
        fires.append(nxt)
        cursor = nxt
        if len(fires) > limit * 4 and len(fires) > 1000:
            # very long downtime: keep only the most recent `limit` candidates
            fires = fires[-limit:]
    return fires[-limit:] if len(fires) > limit else fires
