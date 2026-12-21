"""Unit tests: interval jitter + aligned grids, composite and event triggers (PRD 4)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from taskflow.scheduler.composite import CompositeTrigger
from taskflow.scheduler.cron import CronTrigger
from taskflow.scheduler.event_trigger import EventTrigger, event_type_matches
from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.triggers import build_trigger, trigger_to_spec

NOW = datetime(2026, 6, 1, 9, 2, 30, tzinfo=UTC)


# -- interval jitter ------------------------------------------------------ #
def test_jitter_shifts_fire_within_bound() -> None:
    trigger = IntervalTrigger(every=60, jitter=10)
    anchor = datetime(2026, 6, 1, 9, 0, 0, tzinfo=UTC)
    for _ in range(50):
        fire = trigger.next_fire_time(after=NOW, anchor=anchor)
        grid = IntervalTrigger(every=60).next_fire_time(after=NOW, anchor=anchor)
        assert fire is not None and grid is not None
        # Shift is bounded: [grid, grid + jitter)
        assert 0 <= (fire - grid).total_seconds() < 10


def test_jitter_cannot_exceed_every() -> None:
    with pytest.raises(ValueError, match="jitter"):
        IntervalTrigger(every=60, jitter=120)


def test_no_jitter_is_exact_grid() -> None:
    trigger = IntervalTrigger(every=60)
    anchor = datetime(2026, 6, 1, 9, 0, 0, tzinfo=UTC)
    fire = trigger.next_fire_time(after=NOW, anchor=anchor)
    assert fire == datetime(2026, 6, 1, 9, 3, 0, tzinfo=UTC)


# -- aligned intervals ----------------------------------------------------- #
def test_aligned_interval_snaps_to_wall_clock() -> None:
    # 5-minute alignment: fires at :00, :05, :10 ... regardless of anchor time.
    trigger = IntervalTrigger(every=300, align_to=300)
    awkward_anchor = datetime(2026, 6, 1, 9, 2, 17, tzinfo=UTC)
    fire = trigger.next_fire_time(after=NOW, anchor=awkward_anchor)
    assert fire == datetime(2026, 6, 1, 9, 5, 0, tzinfo=UTC)


def test_aligned_interval_fires_between_enumerates_grid() -> None:
    trigger = IntervalTrigger(every=300, align_to=300)
    anchor = datetime(2026, 6, 1, 9, 2, 17, tzinfo=UTC)
    fires = trigger.fires_between(
        datetime(2026, 6, 1, 9, 4, 0, tzinfo=UTC),
        datetime(2026, 6, 1, 9, 16, 0, tzinfo=UTC),
        anchor=anchor,
    )
    assert [f.minute for f in fires] == [5, 10, 15]


def test_align_to_must_be_positive() -> None:
    with pytest.raises(ValueError, match="align_to"):
        IntervalTrigger(every=60, align_to=0)


def test_interval_round_trip_preserves_jitter_and_alignment() -> None:
    trigger = IntervalTrigger(every=300, fixed_rate=True, jitter=15, align_to=300)
    spec = trigger_to_spec(trigger)
    rebuilt = build_trigger(spec)
    assert rebuilt.jitter == 15
    assert rebuilt.align_to == 300


# -- composite triggers (PRD 4.4) ----------------------------------------- #
def _cron(expression: str) -> CronTrigger:
    pytest.importorskip("croniter")
    return CronTrigger(expression)


def test_composite_or_returns_earliest_member_fire() -> None:
    weekday = _cron("0 9 * * 1-5")
    saturday = _cron("0 12 * * 6")
    composite = CompositeTrigger(operator="or", triggers=(weekday, saturday))
    fire = composite.next_fire_time(after=NOW)
    assert fire is not None
    expected = min(
        t for t in (weekday.next_fire_time(after=NOW), saturday.next_fire_time(after=NOW)) if t
    )
    assert fire == expected


def test_composite_and_requires_all_members_at_same_instant() -> None:
    every_hour = IntervalTrigger(every=3600)
    every_minute = IntervalTrigger(every=60)
    composite = CompositeTrigger(operator="and", triggers=(every_hour, every_minute))
    fire = composite.next_fire_time(
        after=NOW, anchor=datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC)
    )
    # Both fire at every whole hour boundary.
    assert fire is not None
    assert fire.minute == 0 and fire.second == 0
    assert fire > NOW


def test_composite_and_rejects_jittered_members() -> None:
    with pytest.raises(ValueError, match="jitter"):
        CompositeTrigger(
            operator="and",
            triggers=(IntervalTrigger(every=60, jitter=5), IntervalTrigger(every=120)),
        )


def test_composite_exclude_skips_matching_instants() -> None:
    minutes = IntervalTrigger(every=60)
    skip_noon_hour = IntervalTrigger(every=3600)
    composite = CompositeTrigger(
        operator="or", triggers=(minutes,), exclude=(skip_noon_hour,)
    )
    anchor = datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC)
    fire = composite.next_fire_time(after=NOW, anchor=anchor)
    base = minutes.next_fire_time(after=NOW, anchor=anchor)
    assert fire is not None and base is not None
    # The plain interval's next fire is 09:03; exclusion only removes instants
    # where the hourly trigger also fires (whole hours), so 09:03 passes.
    assert fire == base


def test_composite_invalid_operator() -> None:
    with pytest.raises(ValueError, match="operator"):
        CompositeTrigger(operator="xor", triggers=(IntervalTrigger(every=60),))


def test_composite_round_trip() -> None:
    composite = CompositeTrigger(
        operator="or", triggers=(_cron("0 9 * * 1-5"), _cron("0 12 * * 6"))
    )
    spec = trigger_to_spec(composite)
    rebuilt = build_trigger(spec)
    assert isinstance(rebuilt, CompositeTrigger)
    assert rebuilt.operator == "or"


# -- event triggers (PRD 4.1 / 7) ------------------------------------------- #
def test_event_trigger_is_never_time_claimed() -> None:
    trigger = EventTrigger(event_type="customer.created")
    assert trigger.next_fire_time(after=NOW) is None


def test_event_type_matching() -> None:
    assert event_type_matches("customer.created", "customer.created")
    assert event_type_matches("customer.*", "customer.created")
    assert event_type_matches("customer.*", "customer.updated")
    assert not event_type_matches("customer.*", "customer")
    assert not event_type_matches("customer.created", "customer.deleted")
    assert event_type_matches("order.*.paid", "order.express.paid")


def test_event_trigger_round_trip() -> None:
    spec = trigger_to_spec(EventTrigger(event_type="customer.created"))
    assert spec == {"type": "event", "event_type": "customer.created"}
    rebuilt = build_trigger(spec)
    assert isinstance(rebuilt, EventTrigger)
    assert rebuilt.event_type == "customer.created"


def test_event_schedule_spec_requires_event_type() -> None:
    with pytest.raises(ValueError, match="event_type"):
        build_trigger({"type": "event", "event_type": "  "})
