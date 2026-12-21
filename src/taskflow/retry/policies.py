"""Retry decision policy.

A policy answers two questions independently:

* *whether* to retry a failed attempt (:meth:`RetryPolicy.should_retry`)
* *when* the retry should run (:meth:`RetryPolicy.delay_for`, delegated to a
  backoff strategy in ``retry.strategies``)

Retry decisions are pure functions of (exception, attempt) — no I/O, no
global state — which keeps them trivially testable and reusable across
backends.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from taskflow.retry.strategies import compute_delay

__all__ = ["RetryPolicy"]

BackoffName = Literal["fixed", "linear", "exponential"]


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Configuration for retrying failed task attempts.

    ``attempt`` numbers are 1-based (the first execution is attempt 1).
    """

    max_attempts: int = 3
    backoff: BackoffName = "exponential"
    initial_delay: float = 1.0
    max_delay: float = 300.0
    jitter: bool = True
    # Empty ``retry_on`` means "retry on every exception"; ``non_retryable_on``
    # always wins over ``retry_on``.
    retry_on: tuple[type[BaseException], ...] = ()
    non_retryable_on: tuple[type[BaseException], ...] = ()
    # Optional custom predicate: (exception, attempt) -> should_retry.
    predicate: Callable[[BaseException, int], bool] | None = None
    # Optional custom delay strategy overriding ``backoff``.
    delay_strategy: Callable[[int, RetryPolicy], float] | None = None
    _lock: None = field(default=None, repr=False, compare=False)  # reserved

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.initial_delay < 0 or self.max_delay < 0:
            raise ValueError("delays cannot be negative")
        if self.max_delay < self.initial_delay:
            raise ValueError("max_delay cannot be smaller than initial_delay")

    def should_retry(self, exc: BaseException, attempt: int) -> bool:
        """Whether a failure on ``attempt`` should be retried."""
        if attempt >= self.max_attempts:
            return False
        if self.non_retryable_on and isinstance(exc, self.non_retryable_on):
            return False
        if self.retry_on and not isinstance(exc, self.retry_on):
            return False
        if self.predicate is not None:
            return bool(self.predicate(exc, attempt))
        return True

    def delay_for(self, attempt: int) -> float:
        """Seconds to wait before retry number ``attempt + 1``."""
        if self.delay_strategy is not None:
            delay = float(self.delay_strategy(attempt, self))
            return max(0.0, min(delay, self.max_delay))
        return compute_delay(attempt, self)

    @property
    def total_delays_upper_bound(self) -> float:
        """Worst-case total waiting time across all retries (no jitter)."""
        return sum(self.delay_for(a) for a in range(1, self.max_attempts))
