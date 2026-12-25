"""Event triggers: schedules fired by published application events (PRD 4.1).

An ``EventTrigger`` schedule is never claimed by time polling — its
``next_run_at`` stays ``None``. The scheduler engine subscribes to the
application-event engine; when an event whose type matches (exact or
``prefix.*`` wildcard) is emitted, the schedule fires immediately and follows
its overlap policy (except ``queue``) with the event's arrival time as the fire
time.
"""

from __future__ import annotations

import fnmatch
from dataclasses import dataclass
from datetime import datetime

__all__ = ["EventTrigger", "event_type_matches"]


def event_type_matches(pattern: str, event_type: str) -> bool:
    """Event-type match: exact, ``prefix.*`` wildcard, or fnmatch glob.

    ``customer.*`` matches ``customer.created`` and ``customer.updated`` but
    not ``customer``; matching is case-sensitive.
    """
    if pattern == event_type:
        return True
    if pattern.endswith(".*"):
        prefix = pattern[:-1]  # keep the dot
        return event_type.startswith(prefix) and len(event_type) > len(prefix)
    return fnmatch.fnmatchcase(event_type, pattern)


@dataclass(frozen=True, slots=True)
class EventTrigger:
    """Fire when an application event of ``event_type`` occurs."""

    event_type: str

    def next_fire_time(
        self,
        *,
        after: datetime,
        anchor: datetime | None = None,
        last_fire: datetime | None = None,
    ) -> datetime | None:
        # Event-driven schedules are not time-computable; the engine fires
        # them from the event stream. Polling therefore never claims them.
        return None

    def fires_at(self, moment: datetime, *, anchor: datetime | None = None) -> bool:
        return False

    def __repr__(self) -> str:
        return f"EventTrigger(event_type={self.event_type!r})"
