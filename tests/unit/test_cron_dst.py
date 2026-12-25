"""Cron evaluation around clock changes, on the built-in and croniter paths.

Transitions used (UTC instants):

* America/New_York: 2027-11-07 06:00 back 1 h (01:00-02:00 repeats),
  2027-03-14 07:00 forward 1 h (02:00-03:00 is skipped).
* Australia/Lord_Howe: 2027-04-03 15:00 back 30 min (01:30-02:00 repeats on
  the 4th), 2027-10-02 15:30 forward 30 min (02:00-02:30 is skipped on the 3rd).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from taskflow._utils import to_utc
from taskflow.scheduler.cron import CronTrigger

NY = "America/New_York"
LHI = "Australia/Lord_Howe"


@pytest.fixture(params=["builtin", "croniter"])
def cron(request):
    """Build the same schedule through either evaluation path."""
    if request.param == "croniter":
        pytest.importorskip("croniter")

    def build(expression: str, timezone: str) -> CronTrigger:
        # croniter takes over from six fields on; the sixth is the second.
        suffix = " 0" if request.param == "croniter" else ""
        trigger = CronTrigger(expression + suffix, timezone=timezone)
        assert trigger._use_croniter is (request.param == "croniter")
        return trigger

    return build


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def next_utc(trigger: CronTrigger, after: str) -> datetime:
    """Compare in UTC: a local time in a repeated hour never equals a UTC one."""
    nxt = trigger.next_after(utc(after))
    assert nxt is not None
    return nxt.astimezone(UTC)


def fires(trigger: CronTrigger, start: str, end: str) -> list[str]:
    """UTC fire times in ``(start, end]``, following next_after."""
    found: list[str] = []
    cursor = utc(start)
    while (nxt := trigger.next_after(cursor)) is not None and nxt.astimezone(UTC) <= utc(end):
        assert nxt.astimezone(UTC) > cursor, "next run must strictly increase"
        cursor = nxt.astimezone(UTC)
        found.append(cursor.strftime("%H:%M"))
    return found


# -- fall back: the repeated hour ----------------------------------------------
@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("*/15 * * * *", ["05:30", "05:45", "06:00", "06:15", "06:30", "06:45", "07:00"]),
        ("0,30 * * * *", ["05:30", "06:00", "06:30", "07:00"]),  # every hour
        ("0,30 0-23 * * *", ["05:30", "06:00", "06:30", "07:00"]),
        ("*/30 1 * * *", ["05:30", "06:00", "06:30"]),  # repeats within the hour
        ("30 1 * * *", ["05:30"]),  # fixed local time: first pass only
        ("0,30 1 * * *", ["05:30"]),
        ("0 1,2 * * *", ["07:00"]),
        ("30 0-3 * * *", ["05:30"]),
    ],
)
def test_new_york_fall_back(cron, expression, expected) -> None:
    assert fires(cron(expression, NY), "2027-11-07 05:15", "2027-11-07 07:00") == expected


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("*/15 * * * *", ["14:30", "14:45", "15:00", "15:15", "15:30", "15:45"]),
        ("45 * * * *", ["14:45", "15:15"]),
        ("45 1 * * *", ["14:45"]),
        ("0 2 * * *", ["15:30"]),
    ],
)
def test_lord_howe_half_hour_fall_back(cron, expression, expected) -> None:
    assert fires(cron(expression, LHI), "2027-04-03 14:15", "2027-04-03 15:45") == expected


@pytest.mark.parametrize(
    ("timezone", "inside", "sub_hourly", "fixed", "next_fixed"),
    [
        (NY, "2027-11-07 06:05", "2027-11-07 06:15", "30 1 * * *", "2027-11-08 06:30"),
        (LHI, "2027-04-03 15:05", "2027-04-03 15:15", "45 1 * * *", "2027-04-04 15:15"),
    ],
)
def test_first_evaluation_inside_the_second_pass(
    cron, timezone, inside, sub_hourly, fixed, next_fixed
) -> None:
    assert next_utc(cron("*/15 * * * *", timezone), inside) == utc(sub_hourly)
    # The fixed time already had its chance in the first pass.
    assert next_utc(cron(fixed, timezone), inside) == utc(next_fixed)


# -- spring forward: skipped local times run one shift later ---------------------
@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("*/15 * * * *", ["06:45", "07:00", "07:15", "07:30", "07:45", "08:00"]),
        ("30 2 * * *", ["07:30"]),
        ("15,45 2 * * *", ["07:15", "07:45"]),
        ("30 2,3 * * *", ["07:30"]),  # 02:30 lands on 03:30: one fire
        ("0 3 * * *", ["07:00"]),
    ],
)
def test_new_york_spring_forward(cron, expression, expected) -> None:
    assert fires(cron(expression, NY), "2027-03-14 06:30", "2027-03-14 08:00") == expected


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("*/10 * * * *", ["15:20", "15:30", "15:40", "15:50", "16:00"]),
        ("10 2 * * *", ["15:40"]),
        ("10,30 2 * * *", ["15:30", "15:40"]),  # 02:10 lands after the real 02:30
    ],
)
def test_lord_howe_half_hour_spring_forward(cron, expression, expected) -> None:
    assert fires(cron(expression, LHI), "2027-10-02 15:10", "2027-10-02 16:00") == expected


# -- general properties ----------------------------------------------------------
@pytest.mark.parametrize("timezone", [NY, LHI, "Europe/Berlin", "Asia/Kolkata", "UTC"])
def test_every_quarter_hour_is_a_steady_beat_all_year(cron, timezone) -> None:
    """Both zones shift by a multiple of 15 minutes, so the beat never changes."""
    trigger = cron("*/15 * * * *", timezone)
    for start in (
        "2027-03-13",
        "2027-03-27",
        "2027-04-02",
        "2027-10-01",
        "2027-10-30",
        "2027-11-06",
    ):
        cursor = utc(start)
        for _ in range(4 * 24 * 2):
            nxt = trigger.next_after(cursor)
            assert nxt is not None and nxt.astimezone(UTC) - cursor == timedelta(minutes=15)
            cursor = nxt.astimezone(UTC)


@pytest.mark.parametrize("timezone", [NY, LHI])
@pytest.mark.parametrize("expression", ["30 1 * * *", "10 2 * * *", "0 0 * * 0", "15 2 14 3 *"])
def test_fixed_local_times_fire_once_per_matching_day(cron, timezone, expression) -> None:
    trigger = cron(expression, timezone)
    days = []
    cursor = utc("2027-01-01")
    while (nxt := trigger.next_after(cursor)) is not None and nxt.astimezone(UTC) < utc(
        "2028-01-01"
    ):
        assert nxt.astimezone(UTC) > cursor
        cursor = nxt.astimezone(UTC)
        days.append(nxt.date())
    assert len(days) == len(set(days))
    if expression.endswith("* * *"):
        assert len(days) == 365


@pytest.mark.parametrize(
    "expression", ["*/15 * * * *", "30 1 * * *", "15,45 2 * * *", "7 */3 * * *"]
)
def test_chaining_local_results_equals_chaining_utc(cron, expression) -> None:
    """Results are fed back both as local (misfire scan) and UTC (engine) times."""
    trigger = cron(expression, NY)
    for start in ("2027-03-13 12:00", "2027-11-06 12:00"):
        local = utc_cursor = utc(start)
        for _ in range(120):
            local, utc_cursor = trigger.next_after(local), to_utc(trigger.next_after(utc_cursor))
            assert to_utc(local) == utc_cursor


def test_extended_syntax_uses_the_schedule_timezone() -> None:
    pytest.importorskip("croniter")
    trigger = CronTrigger("0 9 * * * 30", timezone=NY)
    assert next_utc(trigger, "2027-01-05 00:00") == utc("2027-01-05 14:00") + timedelta(seconds=30)


def test_every_second_crosses_the_repeated_hour() -> None:
    pytest.importorskip("croniter")
    trigger = CronTrigger("* * * * * *", timezone=NY)
    cursor = utc("2027-11-07 05:59:55")
    for _ in range(10):
        nxt = trigger.next_after(cursor)
        assert nxt is not None and nxt.astimezone(UTC) - cursor == timedelta(seconds=1)
        cursor = nxt.astimezone(UTC)
