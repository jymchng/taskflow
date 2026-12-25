"""Execution control: concurrency slots and rate limits.

Layered controls (PRD 14):

* **Task concurrency** — ``max_concurrency`` on a task definition. Enforced
  locally per worker via semaphores, and *across* workers via lease-set
  primitives when a distributed coordination backend is configured.
* **Queue concurrency** — per-queue limits from ``WorkerConfig.queue_limits``.
* **Global concurrency** — one shared lease set across workers.
* **Rate limiting** — fixed-window, sliding-window and token-bucket
  algorithms over the coordination primitives (atomic on every backend).

Consistency guarantees are those of the underlying backend: process-local
atomic for memory/SQLite coordination, distributed atomic for Redis/
PostgreSQL. Local (in-process) limiters never synchronize between workers —
this is always documented, never hidden.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any

from taskflow.core.task import RateLimitSpec, TaskDefinition
from taskflow.limits.rate_limit import RateLimitExceededError

logger = logging.getLogger("taskflow.limits")

__all__ = ["HeldSlots", "LimitsEnforcer", "RateLimitExceededError", "SlotNotAcquiredError"]


# A slot whose holder died comes free after this time, or after the worker's
# claim lease if that is longer.
_MIN_SLOT_TTL = 300.0


class SlotNotAcquiredError(RuntimeError):
    """A concurrency slot could not be acquired within the wait budget."""


@dataclass(slots=True)
class _LimitSpec:
    key: str
    limit: int


class HeldSlots:
    """The concurrency slots of one attempt.

    A local slot is a semaphore, so giving back one that was never taken would
    raise the limit. This remembers which ones were.
    """

    def __init__(self, limits: LimitsEnforcer, execution_id: str) -> None:
        self._limits = limits
        self._execution_id = execution_id
        self._releases: list[Callable[[], Awaitable[None]]] = []

    async def acquire(
        self, definition: TaskDefinition, *, queue: str, grouping_key: str | None = None
    ) -> None:
        """Wait for the queue, global and task slots and a rate-limit token.

        May raise or be cancelled part-way: call :meth:`release` in any case.
        """
        limits, execution_id = self._limits, self._execution_id
        await limits.acquire_queue_slot(queue, execution_id)
        self._releases.append(lambda: limits.release_queue_slot(queue, execution_id))
        await limits.acquire_global_slot(execution_id)
        self._releases.append(lambda: limits.release_global_slot(execution_id))
        await limits.acquire_rate_token(definition, grouping_key=grouping_key)
        await limits.acquire_task_slot(definition, execution_id)
        self._releases.append(lambda: limits.release_task_slot(definition, execution_id))

    async def release(self) -> None:
        """Give back the slots taken so far. Never raises for a failing backend."""
        await _finish(self._release_all())

    async def _release_all(self) -> None:
        while self._releases:
            release = self._releases.pop()
            try:
                await release()
            except Exception:
                logger.exception("failed to release a concurrency slot of %s", self._execution_id)


class LimitsEnforcer:
    """Acquires task/queue/global concurrency slots and rate-limit tokens."""

    def __init__(
        self,
        *,
        coordination: Any | None = None,
        distributed: bool = False,
        queue_limits: dict[str, int] | None = None,
        global_limit: int | None = None,
        rate_wait_timeout: float = 60.0,
        poll_interval: float = 0.1,
    ) -> None:
        self._coordination = coordination
        self._distributed = distributed and coordination is not None
        self._queue_limits = {q: _normalize_limit(v) for q, v in (queue_limits or {}).items()}
        self._global_limit = _normalize_limit(global_limit) if global_limit else None
        self._rate_wait_timeout = rate_wait_timeout
        self._poll = poll_interval
        self._local_semaphores: dict[str, asyncio.Semaphore] = {}
        # Distributed slots held right now, as (lease set, execution id).
        self._leases: set[tuple[str, str]] = set()
        self._slot_ttl = _MIN_SLOT_TTL

    # ------------------------------------------------------------------ #
    def slots(self, execution_id: str) -> HeldSlots:
        """Slots for one attempt, released together however far it got."""
        return HeldSlots(self, execution_id)

    def keep_slots_for(self, lease_seconds: float) -> None:
        """Make slots last at least as long as a worker's claims."""
        self._slot_ttl = max(self._slot_ttl, lease_seconds)

    async def renew_slots(self) -> None:
        """Extend the lease of every distributed slot held through this object.

        One backend call, however many there are. A slot released meanwhile is
        not taken again.
        """
        if not self._leases:
            return
        renew = getattr(self._coordination, "lease_set_renew", None)
        if renew is None:  # third-party backend predating slot renewal
            return
        leases = sorted(self._leases)
        await renew(leases, ttl=self._slot_ttl, now=await self._coordination_now())

    async def _drop_lease(self, key: str, execution_id: str) -> None:
        assert self._coordination is not None
        self._leases.discard((key, execution_id))
        await self._coordination.lease_set_remove(key, execution_id)

    def _semaphore(self, key: str, limit: int) -> asyncio.Semaphore:
        semaphore = self._local_semaphores.get(key)
        if semaphore is None:
            semaphore = asyncio.Semaphore(limit)
            self._local_semaphores[key] = semaphore
        return semaphore

    async def acquire_task_slot(self, definition: TaskDefinition, execution_id: str) -> None:
        """Wait until a task-level concurrency slot is available."""
        limit = definition.max_concurrency
        if limit is None:
            return
        # Local semaphore first: never oversubscribe this worker.
        semaphore = self._semaphore(f"task:{definition.name}", limit)
        if not self._distributed or self._coordination is None:
            await semaphore.acquire()
            return
        # Distributed: lease set + local guard combined.
        key = f"taskflow:conc:task:{definition.name}"
        await self._wait_for_lease_set(key, limit, execution_id)
        try:
            await semaphore.acquire()
        except BaseException:
            await _finish(self._drop_lease(key, execution_id))
            raise

    async def release_task_slot(self, definition: TaskDefinition, execution_id: str) -> None:
        limit = definition.max_concurrency
        if limit is None:
            return
        # The local part first: it cannot fail.
        semaphore = self._local_semaphores.get(f"task:{definition.name}")
        if semaphore is not None:
            semaphore.release()
        if self._distributed and self._coordination is not None:
            await self._drop_lease(f"taskflow:conc:task:{definition.name}", execution_id)

    async def acquire_queue_slot(self, queue: str, execution_id: str) -> None:
        limit = self._queue_limits.get(queue)
        if limit is None:
            return
        key = f"taskflow:conc:queue:{queue}"
        if self._distributed and self._coordination is not None:
            await self._wait_for_lease_set(key, limit, execution_id)
        else:
            await self._semaphore(key, limit).acquire()

    async def release_queue_slot(self, queue: str, execution_id: str) -> None:
        limit = self._queue_limits.get(queue)
        if limit is None:
            return
        key = f"taskflow:conc:queue:{queue}"
        if self._distributed and self._coordination is not None:
            await self._drop_lease(key, execution_id)
        else:
            semaphore = self._local_semaphores.get(key)
            if semaphore is not None:
                semaphore.release()

    async def acquire_global_slot(self, execution_id: str) -> None:
        if self._global_limit is None:
            return
        key = "taskflow:conc:global"
        if self._distributed and self._coordination is not None:
            await self._wait_for_lease_set(key, self._global_limit, execution_id)
        else:
            await self._semaphore(key, self._global_limit).acquire()

    async def release_global_slot(self, execution_id: str) -> None:
        if self._global_limit is None:
            return
        key = "taskflow:conc:global"
        if self._distributed and self._coordination is not None:
            await self._drop_lease(key, execution_id)
        else:
            semaphore = self._local_semaphores.get(key)
            if semaphore is not None:
                semaphore.release()

    # ------------------------------------------------------------------ #
    async def acquire_rate_token(self, definition: TaskDefinition, *, grouping_key: str | None = None) -> None:
        """Wait until the task's rate limit allows execution.

        Raises ``RateLimitExceededError`` when the configured wait budget
        expires first (the attempt then fails and follows retry policy).
        """
        spec = definition.rate_limit
        if spec is None:
            return
        key = spec.key or f"taskflow:rate:{definition.name}"
        if grouping_key:
            key = f"{key}:{grouping_key}"
        deadline = time.monotonic() + self._rate_wait_timeout
        while True:
            allowed = await self._rate_try(key, spec)
            if allowed:
                return
            if time.monotonic() >= deadline:
                raise RateLimitExceededError(
                    f"rate limit for {definition.name} ({spec.limit} per {spec.window}s) "
                    f"not satisfied within {self._rate_wait_timeout}s"
                )
            await asyncio.sleep(self._poll)

    async def _rate_try(self, key: str, spec: RateLimitSpec) -> bool:
        if self._coordination is None:
            return True  # no coordination configured: rate limiting is disabled
        now = await self._coordination_now()
        if spec.algorithm == "fixed_window":
            count = await self._coordination.incr_window_counter(key, window=spec.window, now=now)
            return count <= spec.limit
        if spec.algorithm == "sliding_window":
            # The hint keeps a refused call out of the window. Counting it would
            # let waiting tasks fill the window with their own polls.
            count = await self._coordination.record_and_count(
                key, window=spec.window, now=now, limit_hint=spec.limit
            )
            return count <= spec.limit
        if spec.algorithm == "token_bucket":
            rate = spec.limit / spec.window
            capacity = spec.burst or spec.limit
            allowed, _wait = await self._coordination.token_bucket_take(
                key, capacity=capacity, refill_rate=rate, now=now
            )
            return allowed
        raise ValueError(f"unknown rate limit algorithm: {spec.algorithm!r}")

    async def _coordination_now(self) -> Any:
        now_method = getattr(self._coordination, "now", None)
        if now_method is not None:
            return await now_method()
        from taskflow._utils import utcnow

        return utcnow()

    async def _wait_for_lease_set(self, key: str, limit: int, execution_id: str) -> None:
        assert self._coordination is not None
        now = await self._coordination_now()
        while True:
            try:
                # Cancelling a backend call does not undo it, so wait for the
                # answer before removing the entry.
                if await _finish(self._try_lease_set(key, limit, execution_id, now)):
                    self._leases.add((key, execution_id))
                    return
            except BaseException:
                await _finish(self._drop_lease(key, execution_id))
                raise
            # Not all at once: see the fallback in _try_lease_set.
            await asyncio.sleep(self._poll * random.uniform(0.5, 1.5))
            now = await self._coordination_now()

    async def _try_lease_set(self, key: str, limit: int, execution_id: str, now: Any) -> bool:
        assert self._coordination is not None
        ttl = self._slot_ttl
        try_add = getattr(self._coordination, "lease_set_try_add", None)
        if try_add is not None:
            return bool(await try_add(key, execution_id, limit=limit, ttl=ttl, now=now))
        # Third-party backend predating the atomic call. Attempts that ask at the
        # same time can all see too many entries, and all have to try again.
        if not await self._coordination.lease_set_add(key, execution_id, ttl=ttl, now=now):
            return False
        if await self._coordination.lease_set_count(key, now=now) <= limit:
            return True
        await self._drop_lease(key, execution_id)
        return False


async def _finish[T](call: Coroutine[Any, Any, T]) -> T:
    """Await *call* to its end; a cancellation is raised only after that."""
    task = asyncio.ensure_future(call)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await asyncio.gather(task, return_exceptions=True)
        raise


def _normalize_limit(value: int) -> int:
    if value < 1:
        raise ValueError("concurrency limits must be >= 1")
    return int(value)
