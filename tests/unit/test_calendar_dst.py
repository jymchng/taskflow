"""Calendar rules around clock changes (same rules as fixed cron times).

Transitions used (UTC instants): America/New_York 2027-03-14 07:00 forward and
2027-11-07 06:00 back; Australia/Lord_Howe (30 min) 2027-10-02 15:30 forward and
2027-04-03 15:00 back; America/Scoresbysund 2027-03-28 01:00 forward, which
skips 23:00-24:00 on the 27th.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta

import pytest

from taskflow.scheduler.calendar import CalendarRule, CalendarTrigger
from taskflow.scheduler.composite import CompositeTrigger
from taskflow.scheduler.cron import CronTrigger

NY = "America/New_York"
LHI = "Australia/Lord_Howe"


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def daily(*times: str, timezone: str = NY) -> CalendarTrigger:
    return CalendarTrigger(
        CalendarRule.daily([time.fromisoformat(t) for t in times]), timezone=timezone
    )


def fires(trigger, start: str, end: str) -> list[str]:
    """UTC fire times in ``(start, end]``, following next_fire_time."""
    found: list[str] = []
    cursor = utc(start)
    while (nxt := trigger.next_fire_time(after=cursor)) is not None:
        nxt = nxt.astimezone(UTC)
        assert nxt > cursor, "next run must strictly increase"
        if nxt > utc(end):
            break
        cursor = nxt
        found.append(cursor.strftime("%H:%M"))
    return found


@pytest.mark.parametrize(
    ("trigger", "expected"),
    [
        (daily("02:15", "03:00"), ["07:00", "07:15"]),  # 02:15 runs at 03:15
        (daily("03:00", "02:45", "02:15"), ["07:00", "07:15", "07:45"]),
        (daily("02:30", "03:30"), ["07:30"]),  # one instant, one fire
        (daily("01:59", "02:00", "03:01"), ["06:59", "07:00", "07:01"]),
    ],
)
def test_no_time_is_lost_when_clocks_go_forward(trigger, expected) -> None:
    assert fires(trigger, "2027-03-14 05:00", "2027-03-14 12:00") == expected


def test_half_hour_shift_forward() -> None:
    trigger = daily("02:10", "02:30", timezone=LHI)
    assert fires(trigger, "2027-10-02 14:00", "2027-10-02 18:00") == ["15:30", "15:40"]


def test_skipped_time_can_land_after_the_next_day_starts() -> None:
    trigger = daily("23:30", "00:00", timezone="America/Scoresbysund")
    expected = ["01:00", "01:30"]  # 00:00 on the 28th, then 23:30 of the 27th at 00:30
    assert fires(trigger, "2027-03-27 12:00", "2027-03-28 12:00") == expected
    # Also when only the earlier day matches, evaluated on the later one.
    rule = CalendarRule.on_dates([date(2027, 3, 27)], [time(23, 30)])
    trigger = CalendarTrigger(rule, timezone="America/Scoresbysund")
    assert trigger.next_after(utc("2027-03-28 01:10")).astimezone(UTC) == utc("2027-03-28 01:30")


@pytest.mark.parametrize(
    ("trigger", "start", "expected"),
    [
        (daily("01:00", "01:30", "02:00"), "2027-11-07 04:30", ["05:00", "05:30", "07:00"]),
        (daily("01:00", "01:30", "02:00"), "2027-11-07 06:05", ["07:00"]),  # inside second pass
        (daily("01:45", "02:00", timezone=LHI), "2027-04-03 14:00", ["14:45", "15:30"]),
        (daily("01:45", "02:00", timezone=LHI), "2027-04-03 15:05", ["15:30"]),
    ],
)
def test_repeated_local_times_fire_in_the_first_pass_only(trigger, start, expected) -> None:
    end = utc(start) + timedelta(hours=4)
    assert fires(trigger, start, end.strftime("%Y-%m-%d %H:%M")) == expected


@pytest.mark.parametrize("timezone", [NY, LHI, "Europe/Berlin", "America/Scoresbysund", "UTC"])
def test_matches_the_equivalent_crons_all_year(timezone) -> None:
    times = ("00:00", "01:30", "02:15", "03:00", "23:30")
    calendar = daily(*times, timezone=timezone)
    crons = CompositeTrigger(
        operator="or",
        triggers=tuple(
            CronTrigger(f"{int(t[3:])} {int(t[:2])} * * *", timezone=timezone) for t in times
        ),
    )
    window = ("2027-01-01 00:00", "2028-01-01 00:00")
    found = fires(calendar, *window)
    assert found == fires(crons, *window)
    assert len(found) >= 365 * len(times) - 1


def test_composite_with_a_calendar_member_keeps_every_time() -> None:
    trigger = CompositeTrigger(
        operator="or", triggers=(daily("02:15", "03:00"), CronTrigger("30 2 * * *", timezone=NY))
    )
    expected = ["07:00", "07:15", "07:30"]
    assert fires(trigger, "2027-03-14 05:00", "2027-03-14 12:00") == expected


def test_exhausted_rule_returns_none() -> None:
    trigger = CalendarTrigger(
        CalendarRule.on_dates([date(2027, 3, 14)], [time(2, 30)]), timezone=NY
    )
    assert trigger.next_after(utc("2027-03-14 07:29")).astimezone(UTC) == utc("2027-03-14 07:30")
    assert trigger.next_after(utc("2027-03-14 07:30")) is None
