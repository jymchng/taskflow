"""Interval trigger tests: fixed-rate vs fixed-delay semantics."""

from datetime import UTC, datetime

import pytest

from taskflow.scheduler.interval import IntervalTrigger


def test_requires_positive_interval():
    with pytest.raises(ValueError):
        IntervalTrigger(every=0)
    with pytest.raises(ValueError):
        IntervalTrigger(every=-5)


def test_fixed_rate_grid_anchored_at_start():
    trigger = IntervalTrigger(every=10, fixed_rate=True)
    anchor = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    after = datetime(2026, 3, 1, 0, 0, 12, tzinfo=UTC)
    nxt = trigger.next_fire_time(after=after, anchor=anchor)
    assert nxt == datetime(2026, 3, 1, 0, 0, 20, tzinfo=UTC)  # grid, not 22s


def test_fixed_rate_after_long_gap_stays_on_grid():
    trigger = IntervalTrigger(every=5, fixed_rate=True)
    anchor = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    after = datetime(2026, 3, 1, 1, 0, 7, tzinfo=UTC)  # over an hour later
    nxt = trigger.next_fire_time(after=after, anchor=anchor)
    assert nxt is not None
    assert (nxt - anchor).total_seconds() % 5 == 0


def test_fixed_delay_measured_from_last_fire():
    trigger = IntervalTrigger(every=10, fixed_rate=False)
    anchor = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    last_fire = datetime(2026, 3, 1, 0, 0, 17, tzinfo=UTC)
    after = datetime(2026, 3, 1, 0, 0, 18, tzinfo=UTC)
    nxt = trigger.next_fire_time(after=after, anchor=anchor, last_fire=last_fire)
    assert nxt == datetime(2026, 3, 1, 0, 0, 27, tzinfo=UTC)


def test_last_fire_before_grid_math():
    trigger = IntervalTrigger(every=15, fixed_rate=True)
    anchor = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    moment = datetime(2026, 3, 1, 0, 1, 2, tzinfo=UTC)  # 62s -> 60s grid point
    last = trigger.last_fire_before(moment=moment, anchor=anchor)
    assert last == datetime(2026, 3, 1, 0, 1, 0, tzinfo=UTC)
    assert trigger.last_fire_before(moment=anchor, anchor=anchor) == anchor
    pre = trigger.last_fire_before(
        moment=datetime(2025, 1, 1, tzinfo=UTC), anchor=anchor
    )
    assert pre is None


def test_fires_between_bounded():
    trigger = IntervalTrigger(every=1, fixed_rate=True)
    anchor = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    fires = trigger.fires_between(
        anchor, datetime(2026, 3, 1, 1, 0, 0, tzinfo=UTC), anchor=anchor, max_count=7
    )
    assert len(fires) == 7
    # latest fires kept (catch forward, not backward)
    assert fires[-1] == datetime(2026, 3, 1, 1, 0, 0, tzinfo=UTC)
