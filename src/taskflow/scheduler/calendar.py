"""Calendar-based scheduling: business-day rules beyond cron.

A :class:`CalendarRule` combines day matching (weekday sets, monthly specs,
explicit dates) with one or more fire times per day. Weekdays use the Python
convention (0 = Monday ... 6 = Sunday); helpers accept names for clarity.

Clock changes follow the rules for fixed cron times (see ``cron.py``): a
skipped local time runs one shift later, a repeated one fires in its first pass
only, and fires strictly increase.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, tzinfo
from typing import Literal

from taskflow._utils import ensure_timezone, to_utc

__all__ = ["CalendarRule", "CalendarTrigger"]

WeekdayName = Literal["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
_WEEKDAY_INDEX: dict[str, int] = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}


@dataclass(frozen=True, slots=True)
class CalendarRule:
    """Declarative calendar rule.

    All provided constraints are ANDed; within a day, every ``times`` entry
    produces one candidate fire. ``monthly_day`` supports -1 for the last day
    of the month; ``nth_weekday`` is ``(n, weekday)`` with negative ``n``
    counting from the end (e.g. ``(-1, 4)`` = last Friday). ``dates`` pins
    exact dates.
    """

    times: tuple[time, ...] = ()
    weekdays: frozenset[int] | None = None  # None = every day
    monthly_day: int | None = None  # 1..31 or -1
    nth_weekday: tuple[int, int] | None = None  # (n, weekday 0=Mon)
    dates: tuple[date, ...] = ()
    exclude_dates: tuple[date, ...] = ()
    extra: dict[str, object] = field(default_factory=dict)  # for custom providers

    # ------------------------------------------------------------------ #
    @classmethod
    def daily(
        cls, at: Sequence[time], *, timezone: str | None = None
    ) -> CalendarRule:
        return cls(times=tuple(at))

    @classmethod
    def on_weekdays(cls, weekdays: Sequence[WeekdayName | int], at: Sequence[time]) -> CalendarRule:
        indexes = frozenset(_normalize_weekday(w) for w in weekdays)
        return cls(weekdays=indexes, times=tuple(at))

    @classmethod
    def monthly(cls, day: int, at: Sequence[time]) -> CalendarRule:
        if day == 0 or day < -1 or day > 31:
            raise ValueError("monthly day must be 1..31 or -1 (last day of month)")
        return cls(monthly_day=day, times=tuple(at))

    @classmethod
    def nth_weekday_of_month(cls, n: int, weekday: WeekdayName | int, at: Sequence[time]) -> CalendarRule:
        if n == 0 or n < -5 or n > 5:
            raise ValueError("nth must be 1..5 or -1..-5")
        return cls(nth_weekday=(n, _normalize_weekday(weekday)), times=tuple(at))

    @classmethod
    def on_dates(cls, dates: Sequence[date], at: Sequence[time]) -> CalendarRule:
        return cls(dates=tuple(dates), times=tuple(at))

    # ------------------------------------------------------------------ #
    def matches_date(self, day: date) -> bool:
        if self.exclude_dates and day in self.exclude_dates:
            return False
        if self.dates:
            return day in self.dates
        if self.weekdays is not None and day.weekday() not in self.weekdays:
            return False
        if self.monthly_day is not None:
            if self.monthly_day == -1:
                if not _is_last_day_of_month(day):
                    return False
            elif day.day != self.monthly_day:
                return False
        if self.nth_weekday is not None:
            n, weekday = self.nth_weekday
            if not _is_nth_weekday(day, n, weekday):
                return False
        return True

    def times_for(self, day: date) -> list[time]:
        return sorted(self.times)


def _normalize_weekday(name_or_index: WeekdayName | int) -> int:
    if isinstance(name_or_index, int):
        if not 0 <= name_or_index <= 6:
            raise ValueError("weekday index must be 0..6 (Monday=0)")
        return name_or_index
    try:
        return _WEEKDAY_INDEX[name_or_index.lower()]
    except (KeyError, AttributeError):
        raise ValueError(f"unknown weekday {name_or_index!r}") from None


def _is_last_day_of_month(day: date) -> bool:
    return (day + timedelta(days=1)).month != day.month


def _is_nth_weekday(day: date, n: int, weekday: int) -> bool:
    if day.weekday() != weekday:
        return False
    occurrences = (day.day - 1) // 7 + 1  # 1-based occurrence within month
    if n > 0:
        return occurrences == n
    # negative: count from the end
    month = day.month
    year = day.year
    last_day = _days_in_month(year, month)
    from_end = (last_day - day.day) // 7 + 1
    return from_end == -n


def _days_in_month(year: int, month: int) -> int:
    if month == 12:
        return 31
    return (date(year + (month == 12), (month % 12) + 1, 1) - date(year, month, 1)).days


class CalendarTrigger:
    """Fire according to a :class:`CalendarRule` in a given timezone."""

    __slots__ = ("_tz", "rule", "timezone")

    def __init__(self, rule: CalendarRule, *, timezone: str | tzinfo = "UTC") -> None:
        if not rule.times and not rule.extra:
            raise ValueError("CalendarRule needs at least one fire time")
        self.rule = rule
        self.timezone = timezone
        self._tz: tzinfo = ensure_timezone(timezone) if isinstance(timezone, str) else timezone

    def next_after(self, after: datetime) -> datetime | None:
        """First fire strictly after *after*, localized in the rule timezone.

        A local time skipped by a clock change runs later than the times that
        follow it, possibly past midnight. So instants are compared, not local
        times, and the days before and after the match are included.

        Rules are searched for about five years; explicit ``dates`` have no limit.
        """
        moment = to_utc(after)
        day = after.astimezone(self._tz).date() - timedelta(days=1)
        earliest: datetime | None = None
        for _ in range(5 * 366 + 7):  # search horizon: ~5 years
            found = [] if earliest is None else [earliest]
            if self.rule.matches_date(day):
                for fire_time in self.rule.times_for(day):
                    candidate = datetime.combine(day, fire_time).replace(tzinfo=self._tz)
                    if to_utc(candidate) > moment:
                        found.append(candidate)
            if earliest is not None:
                return min(found, key=to_utc)
            earliest = min(found, key=to_utc, default=None)
            day += timedelta(days=1)
        if earliest is None:  # explicit dates need no search, however far ahead
            for day in sorted({d for d in self.rule.dates if d >= day}):
                if self.rule.matches_date(day) and (times := self.rule.times_for(day)):
                    return datetime.combine(day, times[0]).replace(tzinfo=self._tz)
        return earliest

    def next_fire_time(
        self,
        *,
        after: datetime,
        anchor: datetime | None = None,
        last_fire: datetime | None = None,
    ) -> datetime | None:
        """Unified trigger interface (delegates to :meth:`next_after`)."""
        return self.next_after(after)

    def __repr__(self) -> str:
        return f"CalendarTrigger(rule={self.rule!r}, timezone={self.timezone!r})"
