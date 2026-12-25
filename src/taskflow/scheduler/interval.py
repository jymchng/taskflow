"""Interval scheduling with explicit fixed-rate and fixed-delay semantics.

* **Fixed rate** (``fixed_rate=True``): fires land on a grid anchored at the
  schedule's start time (``start_at`` or creation time): ``t_n = anchor +
  n * every``. Late engines do not shift the grid; a missed tick is a misfire
  handled by the configured misfire policy.
* **Fixed delay** (``fixed_rate=False``): the next fire is measured from the
  *previous actual fire*, so slow executions push subsequent fires later
  instead of accumulating backlog.
* **Aligned intervals** (``align_to``): with fixed rate, the grid origin is
  snapped to a wall-clock boundary (``align_to=300`` fires at :00/:05/:10 ...),
  independent of when the schedule was created (PRD 4.2).
* **Jitter** (``jitter``): each fire is shifted forward by a random offset in
  ``[0, jitter)`` to prevent thundering herds (PRD 4.2). The offset is bounded
  so it never pushes a fire beyond the next grid slot's *unshifted* time plus
  ``jitter``; grids and misfire scans stay well-defined. Jitter applies at
  dispatch layout only — ``fires_between`` still enumerates unshifted grid
  points so catch-up semantics remain exact.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from taskflow._utils import to_utc

__all__ = ["IntervalTrigger"]


@dataclass(frozen=True, slots=True)
class IntervalTrigger:
    """Recurring execution every ``every`` seconds."""

    every: float
    fixed_rate: bool = True
    # Random dispatch offset (seconds), in [0, jitter). 0 disables jitter.
    jitter: float = 0.0
    # Align the fixed-rate grid to wall-clock multiples of this many seconds
    # (e.g. 300 -> :00, :05, :10 ...). None keeps the natural anchor grid.
    align_to: int | None = None

    def __post_init__(self) -> None:
        if not math.isfinite(self.every) or self.every <= 0:
            raise ValueError(f"interval 'every' must be a positive number of seconds, got {self.every!r}")
        if self.jitter < 0:
            raise ValueError("interval 'jitter' cannot be negative")
        if self.jitter > self.every:
            raise ValueError("interval 'jitter' cannot exceed 'every' (fires would cross grid slots)")
        if self.align_to is not None and self.align_to <= 0:
            raise ValueError("interval 'align_to' must be a positive number of seconds")

    @property
    def timedelta(self) -> timedelta:
        return timedelta(seconds=self.every)

    # ------------------------------------------------------------------ #
    def next_fire_time(
        self,
        *,
        after: datetime,
        anchor: datetime,
        last_fire: datetime | None = None,
    ) -> datetime:
        """Next fire strictly after *after*.

        ``anchor`` is the grid origin (start_at or schedule creation time);
        ``last_fire`` is the previous actual fire time (used for fixed delay).
        Always returns a future time: intervals never exhaust.
        """
        after = to_utc(after)
        if self.fixed_rate:
            anchor_ts = self._grid_origin(anchor)
            k = math.ceil((after.timestamp() - anchor_ts) / self.every - 1e-9)
            k = max(k, 0)
            fire = datetime.fromtimestamp(anchor_ts + k * self.every, tz=UTC)
            if fire <= after:
                # "strictly after" contract: `after` itself landed on the grid.
                k += 1
                fire = datetime.fromtimestamp(anchor_ts + k * self.every, tz=UTC)
            return self._apply_jitter(fire)
        base = to_utc(last_fire) if last_fire is not None else to_utc(anchor)
        candidate = base + self.timedelta
        if candidate <= after:
            candidate = after + self.timedelta
        return candidate

    def _grid_origin(self, anchor: datetime) -> float:
        """Grid origin timestamp, honoring ``align_to`` alignment."""
        anchor_ts = to_utc(anchor).timestamp()
        if self.align_to is None:
            return anchor_ts
        slot = float(self.align_to)
        return math.floor(anchor_ts / slot) * slot

    def _apply_jitter(self, fire: datetime) -> datetime:
        """Shift a fire forward by a bounded random offset (0 disables)."""
        if self.jitter <= 0:
            return fire
        import random

        offset = random.uniform(0.0, self.jitter)
        shifted = fire + timedelta(seconds=offset)
        # Never cross into the next grid slot's shifted territory: clamp to
        # fire + jitter (already guaranteed) — documented dispatch-window bound.
        return shifted

    def last_fire_before(self, *, moment: datetime, anchor: datetime) -> datetime | None:
        """Latest grid fire <= *moment* (fixed rate only; ``None`` pre-anchor)."""
        if not self.fixed_rate:
            return None
        anchor_ts = self._grid_origin(anchor)
        moment_ts = to_utc(moment).timestamp()
        k = math.floor((moment_ts - anchor_ts) / self.every + 1e-9)
        if k < 0:
            return None
        return datetime.fromtimestamp(anchor_ts + k * self.every, tz=UTC)

    def fires_between(
        self,
        start_exclusive: datetime,
        until_inclusive: datetime,
        *,
        anchor: datetime,
        max_count: int = 1000,
    ) -> list[datetime]:
        """Grid fires in ``(start, until]``, ascending, bounded by *max_count*."""
        if not self.fixed_rate:
            # fixed delay has no precomputable grid
            return []
        anchor_ts = self._grid_origin(anchor)
        k0, k1 = self._grid_slots(start_exclusive, until_inclusive, anchor)
        if k1 < k0:
            return []
        if k1 - k0 + 1 > max_count:
            k0 = k1 - max_count + 1
        return [datetime.fromtimestamp(anchor_ts + k * self.every, tz=UTC) for k in range(k0, k1 + 1)]

    def count_between(
        self, start_exclusive: datetime, until_inclusive: datetime, *, anchor: datetime
    ) -> int:
        """How many grid fires ``fires_between`` would return without a bound."""
        if not self.fixed_rate:
            return 0
        k0, k1 = self._grid_slots(start_exclusive, until_inclusive, anchor)
        return max(0, k1 - k0 + 1)

    def _grid_slots(self, start: datetime, until: datetime, anchor: datetime) -> tuple[int, int]:
        """First and last grid index in ``(start, until]``."""
        anchor_ts = self._grid_origin(anchor)
        k0 = math.floor((to_utc(start).timestamp() - anchor_ts) / self.every + 1e-9) + 1
        k1 = math.floor((to_utc(until).timestamp() - anchor_ts) / self.every + 1e-9)
        return k0, k1

    def __repr__(self) -> str:
        mode = "fixed_rate" if self.fixed_rate else "fixed_delay"
        extra = ""
        if self.jitter:
            extra += f", jitter={self.jitter}"
        if self.align_to is not None:
            extra += f", align_to={self.align_to}"
        return f"IntervalTrigger(every={self.every}, {mode}{extra})"
