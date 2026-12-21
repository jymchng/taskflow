"""Calendar rule and trigger tests."""

from datetime import UTC, date, datetime, time

import pytest

from taskflow.scheduler.calendar import CalendarRule, CalendarTrigger


def test_daily_at_times():
    rule = CalendarRule.daily(at=[time(9, 0), time(17, 30)])
    trigger = CalendarTrigger(rule, timezone="UTC")
    after = datetime(2026, 3, 2, 10, 0, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert (nxt.hour, nxt.minute) == (17, 30)
    nxt2 = trigger.next_after(nxt)
    assert nxt2 is not None
    assert nxt2.date() == date(2026, 3, 3)
    assert nxt2.hour == 9


def test_weekday_rule_skips_weekends():
    rule = CalendarRule.on_weekdays(["mon", "tue", "wed", "thu", "fri"], [time(9, 0)])
    trigger = CalendarTrigger(rule, timezone="UTC")
    # Saturday 2026-03-07
    after = datetime(2026, 3, 7, 0, 0, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert nxt.weekday() == 0  # Monday
    assert nxt.date() == date(2026, 3, 9)


def test_first_day_of_month():
    rule = CalendarRule.monthly(1, [time(6, 0)])
    trigger = CalendarTrigger(rule, timezone="UTC")
    after = datetime(2026, 3, 5, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert (nxt.month, nxt.day) == (4, 1)


def test_last_day_of_month():
    rule = CalendarRule.monthly(-1, [time(6, 0)])
    trigger = CalendarTrigger(rule, timezone="UTC")
    after = datetime(2026, 3, 15, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert (nxt.month, nxt.day) == (3, 31)  # March has 31 days


def test_last_friday_of_month():
    rule = CalendarRule.nth_weekday_of_month(-1, "fri", [time(9, 0)])
    trigger = CalendarTrigger(rule, timezone="UTC")
    after = datetime(2026, 3, 1, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert nxt.date() == date(2026, 3, 27)  # last Friday of March 2026
    assert nxt.weekday() == 4


def test_first_friday_of_month():
    rule = CalendarRule.nth_weekday_of_month(1, "fri", [time(9, 0)])
    trigger = CalendarTrigger(rule, timezone="UTC")
    after = datetime(2026, 3, 1, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert nxt.date() == date(2026, 3, 6)


def test_specific_dates_and_exclusions():
    rule = CalendarRule(
        times=(time(12, 0),),
        dates=(date(2026, 5, 1), date(2026, 5, 4)),
        exclude_dates=(date(2026, 5, 4),),
    )
    trigger = CalendarTrigger(rule, timezone="UTC")
    after = datetime(2026, 4, 30, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert nxt.date() == date(2026, 5, 1)
    # strictly-after semantics: before the May 1 fire time we get it, after it: none left
    mid_morning = datetime(2026, 5, 1, 9, 0, tzinfo=UTC)
    nxt2 = trigger.next_after(mid_morning)
    assert nxt2 is not None
    assert nxt2.date() == date(2026, 5, 1) and nxt2.hour == 12
    after_may1 = datetime(2026, 5, 1, 13, 0, tzinfo=UTC)
    nxt3 = trigger.next_after(after_may1)
    assert nxt3 is None  # May 4 excluded, no other dates


def test_working_day_helper_and_validation():
    rule = CalendarRule.on_weekdays(["mon", "tue", "wed", "thu", "fri"], [time(8, 0)])
    assert rule.matches_date(date(2026, 3, 3))  # Tuesday
    assert not rule.matches_date(date(2026, 3, 8))  # Sunday
    with pytest.raises(ValueError):
        CalendarRule.monthly(0, [time(9, 0)])
    with pytest.raises(ValueError):
        CalendarTrigger(CalendarRule(times=()), timezone="UTC")  # no fire times
