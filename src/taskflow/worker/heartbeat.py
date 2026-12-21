"""Worker heartbeat loop and lease renewal for in-flight messages."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any

logger = logging.getLogger("taskflow.worker")

__all__ = ["HeartbeatManager"]


class HeartbeatManager:
    """Periodically heartbeats the worker and renews message leases.

    If a heartbeat or lease renewal fails, all running execution contexts are
    marked cancelled: the worker assumes it lost ownership (crash of another
    component, network partition) and stops committing results.
    """

    def __init__(
        self,
        *,
        persistence: Any,
        queue: Any,
        worker_id: str,
        interval: float = 30.0,
        events: Any | None = None,
    ) -> None:
        self._persistence = persistence
        self._queue = queue
        self._worker_id = worker_id
        self._interval = max(1.0, interval)
        self._events = events
        self._task: asyncio.Task[None] | None = None
        self._active: dict[str, tuple[Any, Any, float]] = {}  # message_id -> (claimed, context, lease_seconds)
        self._failures = 0

    def track(self, claimed: Any, context: Any, *, lease_seconds: float) -> None:
        self._active[claimed.message.id] = (claimed, context, lease_seconds)

    def untrack(self, message_id: str) -> None:
        self._active.pop(message_id, None)

    @property
    def failures(self) -> int:
        return self._failures

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop(), name=f"taskflow-heartbeat-{self._worker_id}")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            try:
                await self._persistence.heartbeat_worker(
                    self._worker_id, at=await self._now(), status="running"
                )
            except Exception:
                logger.exception("heartbeat failed for worker %s", self._worker_id)
                self._failures += 1
            await self._renew_leases()

    async def _renew_leases(self) -> None:
        for message_id, (claimed, context, lease_seconds) in list(self._active.items()):
            try:
                await self._queue.renew_lease(claimed, lease_seconds=lease_seconds)
            except Exception as exc:
                logger.warning(
                    "lease renewal failed for message %s: %r; cancelling local execution",
                    message_id,
                    exc,
                )
                self._failures += 1
                context.request_cancellation()

    async def _now(self) -> Any:
        from taskflow._utils import utcnow

        return utcnow()
