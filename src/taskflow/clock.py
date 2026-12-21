"""Injectable clock abstraction.

Every subsystem that reads wall time accepts a :class:`Clock`. Production code
uses :class:`SystemClock`; deterministic tests inject :class:`FakeClock`
(SCH-010: no arbitrary sleeps, no reliance on real time in scheduling logic).

The clock returns timezone-aware UTC datetimes exclusively.
"""

from __future__ import annotations

import threading
from datetime import UTC, datetime, timedelta
from typing import Protocol, runtime_checkable

__all__ = ["Clock", "FakeClock", "SystemClock"]


@runtime_checkable
class Clock(Protocol):
    """Source of "now". One method, timezone-aware, monotonicity not required."""

    def now(self) -> datetime:
        """Current time as a timezone-aware UTC datetime."""
        ...


class SystemClock:
    """Wall-clock clock (the production default)."""

    __slots__ = ()

    def now(self) -> datetime:
        return datetime.now(tz=UTC)

    def __repr__(self) -> str:
        return "SystemClock()"


class FakeClock:
    """Manually advanced clock for deterministic tests.

    ``advance`` moves time forward and wakes nothing by itself — scheduling
    engines must be driven explicitly (call the loop function under test).
    This keeps determinism absolute: no test ever sleeps waiting for the clock.
    """

    __slots__ = ("_dt", "_lock")

    def __init__(self, start: datetime | None = None) -> None:
        self._dt = start or datetime.now(tz=UTC)
        self._lock = threading.Lock()

    def now(self) -> datetime:
        with self._lock:
            return self._dt

    def set(self, value: datetime) -> datetime:
        """Jump to an absolute time (forward or backward)."""
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        with self._lock:
            self._dt = value.astimezone(UTC)
        return self._dt

    def advance(self, seconds: float) -> datetime:
        """Move forward by *seconds* (negative values are rejected)."""
        if seconds < 0:
            raise ValueError("FakeClock cannot move backwards; use set() explicitly")
        with self._lock:
            self._dt = self._dt + timedelta(seconds=seconds)
            return self._dt

    def __repr__(self) -> str:
        return f"FakeClock({self._dt.isoformat()})"
