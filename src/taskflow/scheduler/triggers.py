"""Trigger construction from persisted schedule specifications.

A schedule record stores a JSON-serializable ``trigger`` dict. This module is
the single place that turns such specs into trigger objects, so adding a new
trigger type means registering one factory here.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from taskflow._utils import to_utc
from taskflow.scheduler.calendar import CalendarRule, CalendarTrigger
from taskflow.scheduler.composite import CompositeTrigger, composite_from_spec, composite_to_spec
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.event_trigger import EventTrigger
from taskflow.scheduler.interval import IntervalTrigger

__all__ = ["OnceTrigger", "build_trigger", "trigger_to_spec"]


@dataclass(frozen=True, slots=True)
class OnceTrigger:
    """A single fire at an exact time (used by ``schedule_once``)."""

    run_at: datetime

    def next_fire_time(
        self,
        *,
        after: datetime,
        anchor: datetime | None = None,
        last_fire: datetime | None = None,
    ) -> datetime | None:
        return self.run_at if to_utc(self.run_at) > to_utc(after) else None

    def __repr__(self) -> str:
        return f"OnceTrigger(run_at={self.run_at.isoformat()!r})"


def build_trigger(spec: dict[str, Any], *, default_timezone: str = "UTC") -> Any:
    """Instantiate a trigger from its serialized specification.

    Spec shapes::

        {"type": "once", "run_at": "<iso>"}
        {"type": "interval", "every": 300, "fixed_rate": true}
        {"type": "cron", "expression": "0 */6 * * *"}
        {"type": "calendar", "rule": {...CalendarRule dict...}}
        {"type": "composite", "operator": "or", "triggers": [...], "exclude": [...]}
        {"type": "event", "event_type": "customer.created"}
    """
    trigger_type = spec.get("type")
    timezone = spec.get("timezone", default_timezone)
    if trigger_type == "once":
        run_at = spec.get("run_at")
        if isinstance(run_at, str):
            run_at = datetime.fromisoformat(run_at)
        if not isinstance(run_at, datetime):
            raise ValueError("once trigger requires run_at datetime")
        return OnceTrigger(run_at=to_utc(run_at))
    if trigger_type == "interval":
        every = spec.get("every")
        if not isinstance(every, (int, float)) or every <= 0:
            raise ValueError("interval trigger requires positive 'every' seconds")
        jitter = spec.get("jitter", 0.0)
        align_to = spec.get("align_to")
        return IntervalTrigger(
            every=float(every),
            fixed_rate=bool(spec.get("fixed_rate", True)),
            jitter=float(jitter) if jitter is not None else 0.0,
            align_to=int(align_to) if align_to is not None else None,
        )
    if trigger_type == "cron":
        expression = spec.get("expression")
        if not isinstance(expression, str) or not expression.strip():
            raise ValueError("cron trigger requires 'expression'")
        return CronTrigger(expression, timezone=timezone)
    if trigger_type == "calendar":
        rule_data = spec.get("rule")
        if not isinstance(rule_data, dict):
            raise ValueError("calendar trigger requires a 'rule' dict")
        rule = _calendar_rule_from_dict(rule_data)
        return CalendarTrigger(rule, timezone=timezone)
    if trigger_type == "composite":
        return composite_from_spec(spec)
    if trigger_type == "event":
        event_type = spec.get("event_type")
        if not isinstance(event_type, str) or not event_type.strip():
            raise ValueError("event trigger requires 'event_type'")
        return EventTrigger(event_type=event_type)
    raise ValueError(f"unknown trigger type: {trigger_type!r}")


def trigger_to_spec(trigger: Any, *, timezone: str | None = None) -> dict[str, Any]:
    """Inverse of :func:`build_trigger` (used when creating schedules)."""
    if isinstance(trigger, OnceTrigger):
        spec: dict[str, Any] = {"type": "once", "run_at": to_utc(trigger.run_at).isoformat()}
    elif isinstance(trigger, IntervalTrigger):
        spec = {"type": "interval", "every": trigger.every, "fixed_rate": trigger.fixed_rate}
        if trigger.jitter:
            spec["jitter"] = trigger.jitter
        if trigger.align_to is not None:
            spec["align_to"] = trigger.align_to
    elif isinstance(trigger, CronTrigger):
        spec = {"type": "cron", "expression": trigger.expression}
    elif isinstance(trigger, CalendarTrigger):
        spec = {"type": "calendar", "rule": _calendar_rule_to_dict(trigger.rule)}
    elif isinstance(trigger, CompositeTrigger):
        spec = composite_to_spec(trigger)
    elif isinstance(trigger, EventTrigger):
        spec = {"type": "event", "event_type": trigger.event_type}
    else:
        raise ValueError(f"unsupported trigger object: {trigger!r}")
    tz = timezone or getattr(trigger, "timezone", None)
    if tz is not None:
        spec["timezone"] = _timezone_name(tz)
    return spec


def _timezone_name(tz: Any) -> str:
    """The IANA name to store for *tz*, which may be a name or a ``tzinfo``."""
    if tz is UTC:
        return "UTC"
    name = tz if isinstance(tz, str) else getattr(tz, "key", None)
    if not isinstance(name, str):
        raise ValueError(
            f"timezone {tz!r} has no IANA name and cannot be stored; "
            "use a name such as 'Europe/Berlin' or a ZoneInfo"
        )
    return name


def _calendar_rule_to_dict(rule: CalendarRule) -> dict[str, Any]:
    return {
        "times": [t.isoformat() for t in rule.times],
        "weekdays": sorted(rule.weekdays) if rule.weekdays is not None else None,
        "monthly_day": rule.monthly_day,
        "nth_weekday": list(rule.nth_weekday) if rule.nth_weekday else None,
        "dates": [d.isoformat() for d in rule.dates],
        "exclude_dates": [d.isoformat() for d in rule.exclude_dates],
        "extra": dict(rule.extra),
    }


def _calendar_rule_from_dict(data: dict[str, Any]) -> CalendarRule:
    from datetime import date as date_cls
    from datetime import time as time_cls

    times = tuple(
        time_cls.fromisoformat(t) if isinstance(t, str) else t for t in data.get("times", ())
    )
    weekdays = data.get("weekdays")
    nth = data.get("nth_weekday")
    dates = tuple(
        date_cls.fromisoformat(d) if isinstance(d, str) else d for d in data.get("dates", ())
    )
    exclude = tuple(
        date_cls.fromisoformat(d) if isinstance(d, str) else d
        for d in data.get("exclude_dates", ())
    )
    return CalendarRule(
        times=times,
        weekdays=frozenset(weekdays) if weekdays is not None else None,
        monthly_day=data.get("monthly_day"),
        nth_weekday=tuple(nth) if nth else None,
        dates=dates,
        exclude_dates=exclude,
        extra=dict(data.get("extra", {})),
    )
