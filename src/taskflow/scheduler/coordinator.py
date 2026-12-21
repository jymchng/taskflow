"""Schedule coordination across multiple scheduler instances.

Correctness never depends on the coordinator: ``claim_due_schedules`` on the
persistence backend is atomic per schedule, so even N concurrent engines
cannot double-dispatch one due fire. The optional *leader lock* is a
contention optimization only — when enabled, one engine per lock key does
the claiming while others idle, reducing database churn.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

logger = logging.getLogger("taskflow.scheduler")

__all__ = ["ScheduleCoordinator"]


class ScheduleCoordinator:
    """Claims due schedules on behalf of one scheduler instance."""

    def __init__(
        self,
        persistence: Any,
        *,
        scheduler_id: str,
        lease_seconds: float = 60.0,
        coordination: Any | None = None,
        leader_lock_key: str | None = None,
    ) -> None:
        self._persistence = persistence
        self._scheduler_id = scheduler_id
        self._lease_seconds = lease_seconds
        self._coordination = coordination
        self._leader_lock_key = leader_lock_key
        self._leader_token: Any = None

    @property
    def scheduler_id(self) -> str:
        return self._scheduler_id

    @property
    def lease_seconds(self) -> float:
        return self._lease_seconds

    async def renew_leadership(self, now: datetime) -> bool:
        """Acquire/renew the optional leader lock. ``True`` when leading."""
        if self._coordination is None or self._leader_lock_key is None:
            return True  # no leader election: every instance participates
        if self._leader_token is not None:
            renewed = await self._coordination.renew_lock(
                self._leader_lock_key,
                owner=self._scheduler_id,
                fence=self._leader_token.fence,
                ttl=self._lease_seconds,
                now=now,
            )
            if renewed is not None:
                return True
            self._leader_token = None
            logger.info("scheduler %s lost leadership", self._scheduler_id)
            return False
        token = await self._coordination.acquire_lock(
            self._leader_lock_key, owner=self._scheduler_id, ttl=self._lease_seconds, now=now
        )
        if token is not None:
            self._leader_token = token
            logger.info("scheduler %s acquired leadership", self._scheduler_id)
            return True
        return False

    async def claim_due(self, now: datetime, *, limit: int = 100) -> list[Any]:
        """Claim due schedules (atomic per schedule on the backend)."""
        return await self._persistence.claim_due_schedules(
            now=now,
            scheduler_id=self._scheduler_id,
            lease_seconds=self._lease_seconds,
            limit=limit,
        )

    async def release(
        self,
        schedule_id: str,
        *,
        next_run_at: datetime | None,
        run_count: int,
        last_run_at: datetime,
        status: Any | None = None,
        expected_revision: int | None = None,
    ) -> bool:
        return await self._persistence.release_schedule_claim(
            schedule_id,
            scheduler_id=self._scheduler_id,
            next_run_at=next_run_at,
            run_count=run_count,
            last_run_at=last_run_at,
            status=status,
            expected_revision=expected_revision,
        )

    async def shutdown(self) -> None:
        if self._leader_token is not None and self._coordination is not None:
            await self._coordination.release_lock(
                self._leader_lock_key, owner=self._scheduler_id, fence=self._leader_token.fence
            )
            self._leader_token = None
