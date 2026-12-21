"""Unit tests: injectable clock (SCH-010)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from taskflow.clock import FakeClock, SystemClock


def test_system_clock_returns_aware_utc() -> None:
    now = SystemClock().now()
    assert now.tzinfo is not None
    assert now.utcoffset() == timedelta(0)


def test_fake_clock_advances_forward() -> None:
    start = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
    clock = FakeClock(start)
    assert clock.now() == start
    assert clock.advance(90) == start + timedelta(seconds=90)
    assert clock.now() == start + timedelta(seconds=90)


def test_fake_clock_cannot_move_backwards() -> None:
    clock = FakeClock()
    with pytest.raises(ValueError, match="backwards"):
        clock.advance(-5)


def test_fake_clock_set_absolute() -> None:
    clock = FakeClock()
    target = datetime(2030, 5, 5, tzinfo=UTC)
    clock.set(target)
    assert clock.now() == target


def test_fake_clock_accepts_naive_datetime_as_utc() -> None:
    clock = FakeClock()
    clock.set(datetime(2031, 1, 1))  # naive
    assert clock.now().tzinfo is UTC


def test_clock_protocol() -> None:
    from taskflow.clock import Clock

    assert isinstance(SystemClock(), Clock)
    assert isinstance(FakeClock(), Clock)
