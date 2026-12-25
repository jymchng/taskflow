"""Five-field cron expression parsing and evaluation.

Implements standard vixie-cron semantics for the five fields
``minute hour day-of-month month day-of-week``:

* ``*`` and ranges (``9-17``), steps (``*/15``, ``10-40/5``, ``5/10``),
  lists (``0,15,30,45``) and month/weekday names (``jan``, ``mon``).
* Day-of-week uses the cron convention (0 or 7 = Sunday).
* The classic day-of-month/day-of-week OR rule: when *both* fields are
  restricted, a date matches if either field matches.

Evaluation is timezone-aware: ``next_after`` returns datetimes localized in
the schedule's timezone, and the instants it returns strictly increase. Around
DST transitions:

* **Skipped local times** (clocks go forward) resolve with ``fold=0``
  semantics: 02:30 runs at the instant that would have been 02:30, which the
  clock then shows as 03:30. Two local times landing on one instant fire once.
* **Repeated local times** (clocks go back) follow the vixie-cron convention.
  An expression whose minute or hour field starts with ``*`` (``*/15 * * * *``,
  ``0 * * * *``, ``*/30 1 * * *``), or whose hour field covers the whole day,
  describes a period and runs through both passes. Any other expression
  (``30 1 * * *``) names fixed local times, which fire in the first pass only.

Extended (second-granularity / 6-field) syntax is available through the
optional ``croniter`` integration (``aiotaskflow[cron]``); see ``CronTrigger``.
croniter only matches local wall-clock times there; the timezone and DST rules
above are the same.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, tzinfo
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

# Clock changes within this distance of an instant can affect its evaluation.
# Must exceed any single shift (at most 2 h in current zones).
_TRANSITION_WINDOW = timedelta(hours=3)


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
        "_repeats",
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

        # Whether local times that occur twice fire twice (see module docstring).
        self._repeats = (
            fields[0][0] in "*?" or fields[1][0] in "*?" or self._covers_day(fields[1])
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
    def _covers_day(hour_expr: str) -> bool:
        try:
            return len(parse_cron_field("hour", hour_expr)) == 24
        except ValueError:
            return False  # croniter-only syntax, or reported by the parser below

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
        """First fire strictly after the instant *after*, in the schedule tz."""
        moment = to_utc(after)
        while True:
            offset = self._offset(moment - _TRANSITION_WINDOW)
            if offset != self._offset(moment + _TRANSITION_WINDOW):
                fire, moment = self._next_near_transition(moment)
                if fire is not None:
                    return fire
                continue  # nothing around the transition; search beyond it
            wall = self._next_wall(self._wall(moment, offset))
            if wall is None:
                return None
            fire = (wall - offset).replace(tzinfo=UTC)
            if fire - moment <= _TRANSITION_WINDOW or all(
                self._offset(fire + d) == offset for d in (-_TRANSITION_WINDOW, _TRANSITION_WINDOW)
            ):
                return fire.astimezone(self._tz)
            # The offset may differ by then. No earlier local time matches, so
            # restart just before the first instant that could show this one.
            moment = fire - _TRANSITION_WINDOW

    def _next_near_transition(self, moment: datetime) -> tuple[datetime | None, datetime]:
        """First fire around the clock change near *moment*, if there is one.

        Also returns the instant up to which the search is complete. Before the
        change local times use the old offset, afterwards the new one, so each
        side is an ordinary search on its own timeline.
        """
        change = self._transition_near(moment)
        old = self._offset(moment - _TRANSITION_WINDOW)
        new = self._offset(moment + _TRANSITION_WINDOW)
        # Skipped local times keep the old offset past a forward change; fixed
        # times do not fire again in the pass repeated by a backward one.
        old_until = change + max(new - old, timedelta(0))
        new_from = change if new > old or self._repeats else change + (old - new)

        fires: list[datetime] = []
        wall = self._next_wall(self._wall(moment, old))
        if wall is not None:
            fire = (wall - old).replace(tzinfo=UTC)
            if fire < old_until:
                fires.append(fire)
        wall = self._next_wall(self._wall(max(moment, new_from - timedelta(microseconds=1)), new))
        if wall is not None:
            fires.append((wall - new).replace(tzinfo=UTC))
        searched = max(moment, change + _TRANSITION_WINDOW)
        fire = min(fires, default=searched + _TRANSITION_WINDOW)
        return (fire.astimezone(self._tz) if fire <= searched else None), searched

    def _transition_near(self, moment: datetime) -> datetime:
        """The first instant of the new offset within the window (bisection)."""
        low = moment.replace(microsecond=0) - _TRANSITION_WINDOW
        high = low + 2 * _TRANSITION_WINDOW + timedelta(seconds=1)
        old = self._offset(low)
        while high - low > timedelta(seconds=1):
            middle = low + timedelta(seconds=(high - low) // timedelta(seconds=2))
            if self._offset(middle) == old:
                low = middle
            else:
                high = middle
        return high

    def _offset(self, moment: datetime) -> timedelta:
        return moment.astimezone(self._tz).utcoffset() or timedelta(0)

    @staticmethod
    def _wall(moment: datetime, offset: timedelta) -> datetime:
        """The naive local time *offset* shows at *moment*."""
        return moment.replace(tzinfo=None) + offset

    def _next_wall(self, naive: datetime) -> datetime | None:
        """First matching naive local time strictly after *naive*."""
        if self._use_croniter:
            from croniter import CroniterBadDateError, croniter

            naive = naive.replace(microsecond=0)
            try:
                matched: datetime = croniter(self.expression, naive).get_next(datetime)
            except CroniterBadDateError:
                # Raises again for a date that never exists; an expression with
                # a year field has simply had its last match.
                croniter(self.expression, naive + timedelta(seconds=1)).get_prev(datetime)
                return None
            return matched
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
            return naive
        return None  # no matching time within the search horizon

    def every_minute_until(self, moment: datetime) -> datetime | None:
        """End of the local hour or day around *moment* that has a fire every minute.

        ``None`` when that is not certain (it may still be so). Lets a composite
        pass over a long exclusion such as ``* * 20-31 12 *`` in large steps.
        """
        if self._use_croniter or not self._repeats or len(self._minutes) < 60:
            return None
        offset = self._offset(moment)
        wall = self._wall(to_utc(moment), offset)
        if not (
            wall.month in self._months and self._day_matches(wall) and wall.hour in self._hours
        ):
            return None
        if len(self._hours) == 24:
            end = wall.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        else:
            end = wall.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        until = (end - offset).replace(tzinfo=UTC)
        return until if self._offset(until) == offset else None

    @property
    def whole_minutes(self) -> bool:
        """Whether every fire is at second 0."""
        return not self._use_croniter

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
