"""Cron parsing and evaluation tests."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from taskflow.scheduler.cron import CronTrigger, parse_cron_field


def test_field_parsing_basics():
    assert parse_cron_field("minute", "*") == frozenset(range(60))
    assert parse_cron_field("minute", "*/15") == frozenset({0, 15, 30, 45})
    assert parse_cron_field("hour", "9-17") == frozenset(range(9, 18))
    assert parse_cron_field("minute", "0,15,30,45") == frozenset({0, 15, 30, 45})
    assert parse_cron_field("month", "jan,jul") == frozenset({1, 7})
    assert parse_cron_field("weekday", "mon-fri") == frozenset({1, 2, 3, 4, 5})
    assert parse_cron_field("weekday", "7") == frozenset({0})  # 7 == sunday
    assert parse_cron_field("minute", "5/10") == frozenset({5, 15, 25, 35, 45, 55})


def test_invalid_expressions_rejected():
    with pytest.raises(ValueError):
        parse_cron_field("minute", "61")
    with pytest.raises(ValueError):
        parse_cron_field("minute", "10-5")
    with pytest.raises(ValueError):
        parse_cron_field("hour", "*/0")
    with pytest.raises(ValueError):
        parse_cron_field("minute", "")
    with pytest.raises(ValueError):
        CronTrigger("0 25 * * *")  # hour out of range
    with pytest.raises(ValueError):
        CronTrigger("not a cron")


def test_next_after_basic_expression():
    trigger = CronTrigger("30 9 * * *", timezone="UTC")
    after = datetime(2026, 3, 1, 8, 0, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert (nxt.hour, nxt.minute) == (9, 30)
    assert nxt.date() == after.date()

    after2 = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    nxt2 = trigger.next_after(after2)
    assert nxt2 is not None
    assert nxt2.date() == after2.date() + timedelta(days=1)


def test_every_six_hours_expression():
    trigger = CronTrigger("0 */6 * * *", timezone="UTC")
    after = datetime(2026, 3, 1, 6, 1, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert (nxt.hour, nxt.minute) == (12, 0)


def test_weekday_expression_skips_weekends():
    trigger = CronTrigger("0 9 * * mon-fri", timezone="UTC")
    # 2026-03-06 is a Friday; next fire after Friday 10:00 is Monday 09:00
    after = datetime(2026, 3, 6, 10, 0, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    assert nxt.weekday() == 0  # Monday
    assert nxt.date() == datetime(2026, 3, 9, tzinfo=UTC).date()


def test_dom_dow_or_semantics():
    # both restricted: matches if either matches (vixie cron rule)
    trigger = CronTrigger("0 0 13 * fri", timezone="UTC")  # 13th OR Friday
    after = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)  # Monday the 2nd
    nxt = trigger.next_after(after)
    assert nxt is not None
    # next Friday is March 6
    assert nxt.date() == datetime(2026, 3, 6, tzinfo=UTC).date()


def test_fires_between():
    trigger = CronTrigger("*/15 * * * *", timezone="UTC")
    start = datetime(2026, 3, 1, 0, 3, tzinfo=UTC)
    until = datetime(2026, 3, 1, 1, 0, tzinfo=UTC)
    fires = trigger.fires_between(start, until)
    assert [f.minute for f in fires] == [15, 30, 45, 0]


def test_timezone_aware_evaluation():
    sgt = timezone(timedelta(hours=8))
    trigger = CronTrigger("0 9 * * *", timezone=sgt)
    after_utc = datetime(2026, 3, 1, 2, 0, tzinfo=UTC)  # 10:00 SGT
    nxt = trigger.next_after(after_utc)
    assert nxt is not None
    # next 09:00 SGT is tomorrow, i.e. 01:00 UTC
    assert nxt.astimezone(UTC) == datetime(2026, 3, 2, 1, 0, tzinfo=UTC)


def test_extended_six_field_syntax_with_croniter():
    pytest.importorskip("croniter")
    from croniter import croniter as croniter_cls

    trigger = CronTrigger("*/10 * * * * *", timezone="UTC")  # seconds-granularity
    after = datetime(2026, 3, 1, 0, 0, 5, tzinfo=UTC)
    nxt = trigger.next_after(after)
    assert nxt is not None
    # delegation test: taskflow must agree with croniter's own evaluation
    oracle = croniter_cls("*/10 * * * * *", after).get_next(datetime).astimezone(UTC)
    assert nxt == oracle


def test_feb_29_search_terminates():
    trigger = CronTrigger("0 0 29 2 *", timezone="UTC")
    after = datetime(2027, 1, 1, tzinfo=UTC)
    nxt = trigger.next_after(after)  # 2028 is the next leap year
    assert nxt is not None
    assert (nxt.year, nxt.month, nxt.day) == (2028, 2, 29)
