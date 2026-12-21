"""Adaptive worker concurrency: an AIMD controller and a resizable gate.

The worker pool historically ran at one fixed concurrency for its whole
lifetime. This module adds a small, deterministic control loop around that
number:

* every completed task reports its latency (and whether processing crashed);
* a bounded sliding window keeps the recent samples and derives a p95;
* while the p95 stays at or below ``target_latency`` the limit grows by
  ``increase_step`` (additive increase);
* when the p95 exceeds the target, or a task/queue operation fails, the limit
  is multiplied by ``decrease_factor`` (multiplicative decrease);
* the limit is always clamped to ``[min_concurrency, max_concurrency]``.

Decisions are sample-count based rather than wall-clock based, so tests are
deterministic. Lowering the limit never cancels running work: the capacity
gate simply stops granting new slots until in-flight tasks finish (graceful
scale-down: stop claiming first, then drain).
"""

from __future__ import annotations

import asyncio
import math
from collections import deque
from typing import Any

from taskflow.config.settings import AdaptiveConcurrencyConfig

__all__ = [
    "AdaptiveConcurrencyController",
    "ResizableSemaphore",
]


class AdaptiveConcurrencyController:
    """AIMD controller for the number of concurrently executing tasks.

    Args:
        config: Validated bounds, target latency and tuning knobs.
        initial: Starting limit (the worker's configured concurrency). It is
            clamped into ``[config.min_concurrency, config.max_concurrency]``;
            when omitted the controller starts at the maximum.
    """

    def __init__(
        self,
        config: AdaptiveConcurrencyConfig,
        *,
        initial: int | None = None,
    ) -> None:
        config.validate()
        self._config = config
        if config.enabled:
            start = config.max_concurrency if initial is None else int(initial)
            self._limit = max(config.min_concurrency, min(config.max_concurrency, start))
        else:
            # Disabled: bounds are inert; keep the requested concurrency.
            self._limit = max(1, config.max_concurrency if initial is None else int(initial))
        self._latencies: deque[float] = deque(maxlen=config.sample_window)
        self._samples_since_change = 0
        self._increases = 0
        self._decreases = 0
        self._errors = 0
        self._last_reason: str | None = None

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #
    @property
    def config(self) -> AdaptiveConcurrencyConfig:
        return self._config

    @property
    def limit(self) -> int:
        """The current concurrency limit."""
        return self._limit

    @property
    def enabled(self) -> bool:
        return self._config.enabled

    def p95_latency(self) -> float | None:
        """p95 of the samples currently in the window (None when empty)."""
        if not self._latencies:
            return None
        ordered = sorted(self._latencies)
        index = max(0, math.ceil(0.95 * len(ordered)) - 1)
        return ordered[index]

    def snapshot(self) -> dict[str, Any]:
        """Plain-data view of the controller, safe to serve over an API."""
        p95 = self.p95_latency()
        return {
            "enabled": self._config.enabled,
            "limit": self._limit,
            "min_concurrency": self._config.min_concurrency,
            "max_concurrency": self._config.max_concurrency,
            "target_latency_ms": round(self._config.target_latency * 1000.0, 3),
            "p95_latency_ms": None if p95 is None else round(p95 * 1000.0, 3),
            "samples": len(self._latencies),
            "increases": self._increases,
            "decreases": self._decreases,
            "errors": self._errors,
            "last_reason": self._last_reason,
        }

    # ------------------------------------------------------------------ #
    # Control loop
    # ------------------------------------------------------------------ #
    def observe(self, latency: float, *, failed: bool = False) -> int:
        """Feed one completed task; returns the (possibly changed) limit.

        Latency is always recorded (the pool metrics report p95 even when the
        controller is disabled); the limit only moves when ``enabled``.
        """
        self._latencies.append(max(0.0, float(latency)))
        if not self._config.enabled:
            return self._limit
        self._samples_since_change += 1
        if failed:
            self._errors += 1
            self._decrease("processing_error")
            return self._limit
        # Wait for a full window and a short cooldown after the last change
        # before evaluating again, so one slow sample cannot collapse the pool
        # and one fast sample cannot immediately re-grow it.
        if len(self._latencies) < self._config.sample_window:
            return self._limit
        if self._samples_since_change < self._cooldown:
            return self._limit
        p95 = self.p95_latency() or 0.0
        if p95 > self._config.target_latency:
            self._decrease("latency_over_target")
        else:
            self._increase()
        return self._limit

    def record_error(self, reason: str = "error") -> int:
        """Back off after an infrastructure error (e.g. a failed dequeue)."""
        if not self._config.enabled:
            return self._limit
        self._errors += 1
        self._decrease(reason)
        return self._limit

    def set_limit(self, limit: int) -> int:
        """Force the limit (operator override); clamped to the hard bounds.

        The next observations may still adapt from the new value: an override
        retargets the pool, it does not disable the controller.
        """
        if self._config.enabled:
            self._limit = max(
                self._config.min_concurrency, min(self._config.max_concurrency, int(limit))
            )
        else:
            self._limit = max(1, int(limit))
        self._samples_since_change = 0
        self._latencies.clear()
        return self._limit

    # ------------------------------------------------------------------ #
    # Internals
    # ------------------------------------------------------------------ #
    @property
    def _cooldown(self) -> int:
        return max(1, self._config.sample_window)

    def _increase(self) -> None:
        self._samples_since_change = 0
        if self._limit >= self._config.max_concurrency:
            self._last_reason = "at_max"
            return
        self._limit = min(self._config.max_concurrency, self._limit + self._config.increase_step)
        self._increases += 1
        self._last_reason = "latency_within_target"

    def _decrease(self, reason: str) -> None:
        if self._limit <= self._config.min_concurrency:
            self._last_reason = f"{reason}:at_min"
            return
        lowered = int(self._limit * self._config.decrease_factor)
        # Always make progress downwards (factor 0.9 on a limit of 2 must still
        # step to 1) and never cross the configured floor.
        lowered = max(self._config.min_concurrency, min(self._limit - 1, lowered))
        self._limit = lowered
        self._decreases += 1
        self._samples_since_change = 0
        self._last_reason = reason
        # Samples observed at the old limit say little about the new one;
        # start a fresh window so the next decision is based on new evidence.
        self._latencies.clear()


class ResizableSemaphore:
    """A semaphore whose limit can be raised or lowered at runtime.

    Lowering the limit is cooperative: permits already held keep running, no
    new permit is granted until the number in use drops below the new limit,
    and waiters are served FIFO as capacity frees up. That is exactly the
    graceful scale-down contract of the worker (stop claiming, then drain).

    Raising the limit immediately wakes waiting acquirers. A woken waiter that
    is cancelled before resuming passes its wake-up on, so a slot is never
    lost.
    """

    def __init__(self, limit: int) -> None:
        if limit < 1:
            raise ValueError("semaphore limit must be >= 1")
        self._limit = int(limit)
        self._in_use = 0
        self._waiters: deque[asyncio.Future[None]] = deque()

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def in_use(self) -> int:
        return self._in_use

    @property
    def available(self) -> int:
        return max(0, self._limit - self._in_use)

    @property
    def waiting(self) -> int:
        return sum(1 for waiter in self._waiters if not waiter.done())

    async def acquire(self) -> None:
        while self._in_use >= self._limit:
            waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._waiters.append(waiter)
            try:
                await waiter
            except asyncio.CancelledError:
                if waiter.done() and not waiter.cancelled():
                    # We were granted a wake-up but will not use it: hand it on.
                    self._wake_waiters()
                elif waiter in self._waiters:
                    self._waiters.remove(waiter)
                raise
        self._in_use += 1

    def release(self) -> None:
        if self._in_use <= 0:
            raise RuntimeError("release() called more often than acquire()")
        self._in_use -= 1
        self._wake_waiters()

    def set_limit(self, limit: int) -> None:
        if limit < 1:
            raise ValueError("semaphore limit must be >= 1")
        self._limit = int(limit)
        self._wake_waiters()

    def _wake_waiters(self) -> None:
        free = self._limit - self._in_use
        while free > 0 and self._waiters:
            waiter = self._waiters.popleft()
            if waiter.done():
                continue
            waiter.set_result(None)
            free -= 1
