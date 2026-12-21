"""Five-field cron expression parsing and evaluation.

Implements standard vixie-cron semantics for the five fields
``minute hour day-of-month month day-of-week``:

* ``*`` and ranges (``9-17``), steps (``*/15``, ``10-40/5``, ``5/10``),
  lists (``0,15,30,45``) and month/weekday names (``jan``, ``mon``).
* Day-of-week uses the cron convention (0 or 7 = Sunday).
* The classic day-of-month/day-of-week OR rule: when *both* fields are
  restricted, a date matches if either field matches.

Evaluation is timezone-aware: ``next_after`` returns datetimes localized in
the schedule's timezone. Around DST transitions, nonexistent local times
resolve with ``fold=0`` semantics; documented behaviour, tested with fixed
offset zones and a standard zoneinfo zone.

Extended (second-granularity / 6-field) syntax is available through the
optional ``croniter`` integration (``taskflow[cron]``); see ``CronTrigger``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, tzinfo
from typing import Any

from taskflow._utils import ensure_timezone, to_utc

__all__ = ["CronTrigger", "parse_cron_field"]

_MONTHS = {"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
           "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12}
_DAYS = {"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6}

_FIELD_RANGES: dict[str, tuple[int, int]] = {
    "minute": (0, 59),
    "hour": (0, 23),
    "day": (1, 31),
    "month": (1, 12),
    "weekday": (0, 6),
}


def _resolve_atom(text: str, aliases: dict[str, int] | None) -> int:
    if aliases:
        value = aliases.get(text)
        if value is not None:
            return value
    try:
        return int(text)
    except ValueError:
        raise ValueError(f"invalid cron value {text!r}") from None


def parse_cron_field(
    field: str,
    expression: str,
    *,
    aliases: dict[str, int] | None = None,
) -> frozenset[int]:
    """Parse one cron field into the set of matching integers.

    Month and weekday name aliases (jan, mon, ...) are supported by default.
    """
    low, high = _FIELD_RANGES[field]
    if aliases is None:
        aliases = {"month": _MONTHS, "weekday": _DAYS}.get(field)
    values: set[int] = set()
    for part in expression.split(","):
        token = part.strip().lower()
        if not token:
            raise ValueError(f"empty cron field component in {field!r}: {expression!r}")
        step = 1
        if "/" in token:
            token, step_text = token.split("/", 1)
            try:
                step = int(step_text)
            except ValueError:
                raise ValueError(f"invalid cron step {step_text!r} in field {field!r}") from None
            if step <= 0:
                raise ValueError(f"cron step must be positive in field {field!r}")
        if token in ("*", "?"):
            start, end = low, high
        elif "-" in token:
            left, right = token.split("-", 1)
            start, end = _resolve_atom(left, aliases), _resolve_atom(right, aliases)
        else:
            start = end = _resolve_atom(token, aliases)
            if "/" in part:  # "5/10" -> every 10 starting at 5
                end = high
        if start > end:
            raise ValueError(f"cron range start > end in field {field!r}: {part!r}")
        for value in range(start, end + 1, step):
            if value < low or value > high + (1 if field == "weekday" else 0):
                raise ValueError(f"cron value {value} out of range for field {field!r}")
            if field == "weekday" and value == 7:
                value = 0  # 7 is an alias for Sunday
            values.add(value)
    if not values:
        raise ValueError(f"cron field {field!r} matched no values: {expression!r}")
    return frozenset(values)


class CronTrigger:
    """Fire according to a five-field cron expression in a given timezone."""

    _minutes: frozenset[int]
    _hours: frozenset[int]
    _dom: frozenset[int]
    _months: frozenset[int]
    _dow: frozenset[int]

    __slots__ = (
        "_croniter",
        "_dom",
        "_dom_restricted",
        "_dow",
        "_dow_restricted",
        "_hours",
        "_minutes",
        "_months",
        "_tz",
        "_use_croniter",
        "expression",
        "timezone",
    )

    def __init__(
        self,
        expression: str,
        *,
        timezone: str | tzinfo = "UTC",
        engine: str = "auto",
    ) -> None:
        self.expression = expression.strip()
        self.timezone = timezone if isinstance(timezone, (str, tzinfo)) else "UTC"
        self._tz: tzinfo = ensure_timezone(timezone) if isinstance(timezone, str) else timezone

        fields = self.expression.split()
        if len(fields) == 5:
            self._use_croniter = False
        elif len(fields) >= 6 and engine in ("auto", "croniter") and self._croniter_available():
            self._use_croniter = True
        else:
            raise ValueError(
                f"cron expression {self.expression!r} must have exactly 5 fields "
                "(extended syntax requires the optional croniter dependency)"
            )

        if self._use_croniter:
            self._croniter: Any = self._make_croniter(self.expression)
            self._minutes = self._hours = self._dom = self._months = self._dow = frozenset()
            self._dom_restricted = self._dow_restricted = False
        else:
            minute_expr, hour_expr, dom_expr, month_expr, dow_expr = fields
            self._minutes = parse_cron_field("minute", minute_expr)
            self._hours = parse_cron_field("hour", hour_expr)
            self._dom = parse_cron_field("day", dom_expr)
            self._months = parse_cron_field("month", month_expr, aliases=_MONTHS)
            self._dow = parse_cron_field("weekday", dow_expr, aliases=_DAYS)
            self._dom_restricted = self._dom != frozenset(range(1, 32))
            self._dow_restricted = self._dow != frozenset(range(7))
            self._croniter = None

    # ------------------------------------------------------------------ #
    @staticmethod
    def _croniter_available() -> bool:
        try:
            import croniter  # noqa: F401
        except ImportError:
            return False
        return True

    @staticmethod
    def _make_croniter(expression: str) -> Any:
        from croniter import croniter

        return croniter(expression)

    def next_after(self, after: datetime) -> datetime | None:
        """First fire strictly after *after* (aware datetime in schedule tz)."""
        if self._use_croniter:
            from croniter import croniter

            base = to_utc(after)
            iterator = croniter(self.expression, base)
            nxt = iterator.get_next(datetime)
            return nxt.astimezone(self._tz) if nxt.tzinfo else nxt.replace(tzinfo=self._tz)
        naive = after.astimezone(self._tz).replace(tzinfo=None)
        naive = naive.replace(second=0, microsecond=0) + timedelta(minutes=1)
        for _ in range(500_000):
            if naive.month not in self._months:
                naive = self._first_of_next_month(naive)
                continue
            if not self._day_matches(naive):
                naive = (naive + timedelta(days=1)).replace(hour=0, minute=0)
                continue
            if naive.hour not in self._hours:
                naive = (naive + timedelta(hours=1)).replace(minute=0)
                continue
            if naive.minute not in self._minutes:
                naive = naive + timedelta(minutes=1)
                continue
            return naive.replace(tzinfo=self._tz)
        return None  # no matching time within the search horizon

    def next_fire_time(
        self,
        *,
        after: datetime,
        anchor: datetime | None = None,
        last_fire: datetime | None = None,
    ) -> datetime | None:
        """Unified trigger interface (delegates to :meth:`next_after`)."""
        return self.next_after(after)

    def fires_between(
        self, start_exclusive: datetime, until_inclusive: datetime, *, max_count: int = 1000
    ) -> list[datetime]:
        """All fires in ``(start, until]``, ascending, bounded by *max_count*."""
        fires: list[datetime] = []
        cursor = start_exclusive
        while len(fires) < max_count:
            nxt = self.next_after(cursor)
            if nxt is None or to_utc(nxt) > to_utc(until_inclusive):
                break
            fires.append(nxt)
            cursor = nxt
        return fires

    # ------------------------------------------------------------------ #
    def _day_matches(self, naive: datetime) -> bool:
        dom_ok = naive.day in self._dom
        cron_dow = (naive.weekday() + 1) % 7  # python Mon=0..Sun=6 -> cron Sun=0..Sat=6
        dow_ok = cron_dow in self._dow
        if self._dom_restricted and self._dow_restricted:
            return dom_ok or dow_ok
        if self._dom_restricted:
            return dom_ok
        if self._dow_restricted:
            return dow_ok
        return True

    @staticmethod
    def _first_of_next_month(naive: datetime) -> datetime:
        if naive.month == 12:
            return naive.replace(year=naive.year + 1, month=1, day=1, hour=0, minute=0)
        return naive.replace(month=naive.month + 1, day=1, hour=0, minute=0)

    def __repr__(self) -> str:
        return f"CronTrigger({self.expression!r}, timezone={self.timezone!r})"
