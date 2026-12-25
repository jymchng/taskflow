"""Worker heartbeat loop and lease renewal for in-flight messages."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable
from typing import Any

logger = logging.getLogger("taskflow.worker")

__all__ = ["HeartbeatManager"]


class HeartbeatManager:
    """Periodically heartbeats the worker and renews the leases it holds.

    Attempts are tracked by execution id, not by message: a worker can claim its
    own message again while its previous attempt is still unwinding.

    Each in-flight attempt holds two leases: one on its execution record and
    one on its queue message. Both are renewed together, because recovery
    requeues an invocation as soon as the record's lease expires.

    If a renewal fails, that attempt's context is marked cancelled: the worker
    assumes it lost ownership (crash of another component, network partition).
    When the backend refuses the record's fence, ownership is certainly gone
    and neither lease is renewed again.
    """

    def __init__(
        self,
        *,
        persistence: Any,
        queue: Any,
        worker_id: str,
        interval: float = 30.0,
        events: Any | None = None,
        renew_slots: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._renew_slots = renew_slots
        self._persistence = persistence
        self._queue = queue
        self._worker_id = worker_id
        self._interval = max(1.0, interval)
        self._events = events
        self._task: asyncio.Task[None] | None = None
        # execution_id -> (claimed, context, lease_seconds, execution_id)
        self._active: dict[str, tuple[Any, Any, float, str]] = {}
        self._failures = 0

    def track(self, claimed: Any, context: Any, *, lease_seconds: float, execution_id: str) -> None:
        self._active[execution_id] = (claimed, context, lease_seconds, execution_id)

    def untrack(self, execution_id: str) -> None:
        self._active.pop(execution_id, None)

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
            await self.beat()

    async def beat(self) -> None:
        """Report the worker alive and renew all it holds, once."""
        try:
            await self._persistence.heartbeat_worker(
                self._worker_id, at=await self._now(), status="running"
            )
        except Exception:
            logger.exception("heartbeat failed for worker %s", self._worker_id)
            self._failures += 1
        if self._renew_slots is not None:
            try:
                await self._renew_slots()
            except Exception:
                # The tasks go on: this risks exceeding a limit, not ownership.
                logger.warning(
                    "could not renew the concurrency slots of worker %s",
                    self._worker_id,
                    exc_info=True,
                )
                self._failures += 1
        await self._renew_leases()

    async def _renew_leases(self) -> None:
        for claimed, context, lease_seconds, execution_id in list(self._active.values()):
            try:
                owned = await self._renew_execution(claimed, execution_id, lease_seconds)
                if execution_id not in self._active:
                    continue  # finished while renewing: nothing left to hold
                if owned:
                    await self._queue.renew_lease(claimed, lease_seconds=lease_seconds)
                    continue
                logger.warning(
                    "execution %s is no longer owned by this worker; cancelling local execution",
                    execution_id,
                )
                self.untrack(execution_id)
            except Exception as exc:
                logger.warning(
                    "lease renewal failed for message %s: %r; cancelling local execution",
                    claimed.message.id,
                    exc,
                )
            self._failures += 1
            context.request_cancellation()

    async def _renew_execution(self, claimed: Any, execution_id: str, lease_seconds: float) -> bool:
        renew = getattr(self._persistence, "renew_execution_lease", None)
        if renew is None:  # third-party backend predating record renewal
            return True
        return bool(await renew(execution_id, fence=claimed.lease.fence, lease_seconds=lease_seconds))

    async def _now(self) -> Any:
        from taskflow._utils import utcnow

        return utcnow()
