"""Misfire policy tests."""

from datetime import UTC, datetime, timedelta

from taskflow.scheduler.interval import IntervalTrigger
from taskflow.scheduler.misfires import MisfirePolicy, resolve_misfires


class FakeTrigger:
    """Deterministic trigger: fires every 10s on the grid from t0=0."""

    def __init__(self, every: float = 10.0) -> None:
        self.every = every

    def next_fire_time(self, *, after, anchor=None, last_fire=None):
        ts = after.timestamp()
        k = int(ts // self.every) + 1
        return datetime.fromtimestamp(k * self.every, tz=UTC)

    def fires_between(self, start_exclusive, until_inclusive, *, anchor=None, max_count=1000):
        fires = []
        cursor = start_exclusive
        while len(fires) < max_count:
            nxt = self.next_fire_time(after=cursor)
            if nxt > until_inclusive:
                break
            fires.append(nxt)
            cursor = nxt
        return fires


T0 = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)


def test_within_grace_is_normal_fire():
    trigger = FakeTrigger(every=10)
    now = T0 + timedelta(seconds=31)  # last due fire at 30s, 1s late
    decision = resolve_misfires(
        trigger, last_run=T0 + timedelta(seconds=20), now=now,
        grace_seconds=5, policy=MisfirePolicy.SKIP, catchup_limit=10,
    )
    assert len(decision.fire_times) == 1
    assert decision.fire_times[0].timestamp() == (T0 + timedelta(seconds=30)).timestamp()


def test_skip_policy_drops_missed():
    trigger = FakeTrigger(every=10)
    last_run = T0
    now = T0 + timedelta(seconds=97)  # fires at 10..90 missed, well beyond grace
    decision = resolve_misfires(
        trigger, last_run=last_run, now=now,
        grace_seconds=5, policy=MisfirePolicy.SKIP, catchup_limit=10,
    )
    assert decision.fire_times == []
    assert decision.skipped_count > 0
    assert decision.next_after is not None
    assert decision.next_after > now


def test_fire_once_coalesces():
    trigger = FakeTrigger(every=10)
    now = T0 + timedelta(seconds=97)
    decision = resolve_misfires(
        trigger, last_run=T0, now=now,
        grace_seconds=5, policy=MisfirePolicy.FIRE_ONCE, catchup_limit=10,
    )
    assert len(decision.fire_times) == 1
    assert decision.next_after is not None


def test_fire_latest_runs_most_recent_missed():
    trigger = FakeTrigger(every=10)
    now = T0 + timedelta(seconds=97)
    decision = resolve_misfires(
        trigger, last_run=T0, now=now,
        grace_seconds=5, policy=MisfirePolicy.FIRE_LATEST, catchup_limit=10,
    )
    assert len(decision.fire_times) == 1
    assert decision.fire_times[0].timestamp() == (T0 + timedelta(seconds=90)).timestamp()


def test_fire_all_bounded_by_catchup_limit():
    trigger = FakeTrigger(every=10)
    now = T0 + timedelta(seconds=97)
    decision = resolve_misfires(
        trigger, last_run=T0, now=now,
        grace_seconds=5, policy=MisfirePolicy.FIRE_ALL, catchup_limit=3,
    )
    assert len(decision.fire_times) == 3  # latest 3 kept: 70, 80, 90
    assert decision.fire_times[0].timestamp() == (T0 + timedelta(seconds=70)).timestamp()


def test_no_due_fires_returns_empty():
    trigger = FakeTrigger(every=10)
    now = T0 + timedelta(seconds=5)
    decision = resolve_misfires(
        trigger, last_run=T0, now=now,
        grace_seconds=5, policy=MisfirePolicy.FIRE_ONCE, catchup_limit=10,
    )
    assert decision.fire_times == []
    assert decision.next_after is not None


def test_real_interval_fixed_rate_long_downtime():
    trigger = IntervalTrigger(every=60, fixed_rate=True)
    anchor = T0
    now = T0 + timedelta(hours=2, seconds=31)  # latest fire (T0+2h) is 31s late > grace
    decision = resolve_misfires(
        trigger, last_run=T0, now=now,
        grace_seconds=30, policy=MisfirePolicy.SKIP, catchup_limit=5, anchor=anchor,
    )
    assert decision.fire_times == []
    nxt = decision.next_after
    assert nxt is not None and nxt > now
