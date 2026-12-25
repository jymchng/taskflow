"""Shared backend infrastructure: coordination primitives protocol.

Every backend family (memory, SQLite, Redis, PostgreSQL) exposes the same
small set of *atomic coordination primitives*. Higher-level features —
distributed locks with fencing, rate limiting, concurrency slots — are built
exclusively on these primitives, so each backend implements a handful of
operations instead of duplicating feature logic.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

__all__ = ["CoordinationBackend", "FenceToken"]


@dataclass(frozen=True, slots=True)
class FenceToken:
    """Monotonic fencing token returned by successful lock acquisitions."""

    key: str
    owner: str
    fence: int
    expires_at: datetime


@runtime_checkable
class CoordinationBackend(Protocol):
    """Atomic primitives shared by all backends.

    Consistency guarantees are documented per implementation: memory provides
    process-local atomicity; SQLite provides serializable transactions;
    Redis and PostgreSQL provide distributed atomicity.
    """

    # -- locks (distributed coordination, scheduler leadership, ...) ------
    async def acquire_lock(self, key: str, *, owner: str, ttl: float, now: datetime) -> FenceToken | None:
        """Try to acquire *key*; returns a fencing token or ``None`` when held.

        Expired locks are stealable. Every successful acquisition increments
        the fence counter for the key.
        """
        ...

    async def release_lock(self, key: str, *, owner: str, fence: int) -> bool:
        """Release only when still owned with the given fence."""
        ...

    async def renew_lock(self, key: str, *, owner: str, fence: int, ttl: float, now: datetime) -> datetime | None:
        """Extend the lock; returns the new expiry or ``None`` when lost."""
        ...

    # -- counters (rate limiting) -----------------------------------------
    async def incr_window_counter(self, key: str, *, window: float, now: datetime, amount: int = 1) -> int:
        """Increment a fixed-window counter bucket; returns the new value.

        Buckets expire after ``window`` seconds. Atomic.
        """
        ...

    async def record_and_count(self, key: str, *, window: float, now: datetime, limit_hint: int = 0) -> int:
        """Record an event timestamp and return how many events fall inside
        the sliding window ending at ``now`` (sliding-window limiter).

        With ``limit_hint`` > 0, an event that would exceed it is included in
        the returned number but not recorded. Atomic.
        """
        ...

    async def token_bucket_take(
        self, key: str, *, capacity: int, refill_rate: float, now: datetime, cost: int = 1
    ) -> tuple[bool, float]:
        """Atomically take *cost* tokens; returns (allowed, seconds_until_next_token)."""
        ...

    # -- lease sets (distributed concurrency slots) ------------------------
    async def lease_set_add(self, key: str, member: str, *, ttl: float, now: datetime) -> bool:
        """Add a member with a lease; returns ``False`` if already present."""
        ...

    async def lease_set_remove(self, key: str, member: str) -> bool: ...

    async def lease_set_try_add(
        self, key: str, member: str, *, limit: int, ttl: float, now: datetime
    ) -> bool:
        """Add a member with a lease if the set has fewer than *limit*. Atomic.

        Returns ``False`` when it is full or the member is already present.
        """
        ...

    async def lease_set_renew(
        self, leases: Sequence[tuple[str, str]], *, ttl: float, now: datetime
    ) -> None:
        """Extend the lease of each ``(key, member)`` that is still present.

        Must not add a missing one: it may just have been released. Workers call
        this with every heartbeat, so use one round trip for all of them.
        Without this method a slot is lost when its first lease ends.
        """
        ...

    async def lease_set_count(self, key: str, *, now: datetime) -> int:
        """Prune expired members, then count."""
        ...

    async def lease_set_has(self, key: str, member: str, *, now: datetime) -> bool: ...

    # -- ops ----------------------------------------------------------------
    async def cleanup(self, *, now: datetime) -> dict[str, int]: ...
    async def health(self) -> dict[str, Any]: ...
