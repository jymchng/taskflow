"""Backoff delay strategies."""

from __future__ import annotations

import random
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from taskflow.retry.policies import RetryPolicy

__all__ = ["compute_delay"]


def compute_delay(attempt: int, policy: RetryPolicy) -> float:
    """Compute the delay before the next retry.

    ``attempt`` is the 1-based number of the attempt that just failed.

    * ``fixed``:        ``initial_delay`` every time.
    * ``linear``:       ``initial_delay * attempt``.
    * ``exponential``:  ``initial_delay * 2 ** (attempt - 1)``.

    The raw delay is clamped to ``[0, max_delay]``. When ``jitter`` is
    enabled, uniform jitter of +/-25% is applied *after* clamping (and
    re-clamped), which avoids synchronized retry storms across workers while
    keeping the documented upper bound.
    """
    if policy.backoff == "fixed":
        delay = policy.initial_delay
    elif policy.backoff == "linear":
        delay = policy.initial_delay * attempt
    elif policy.backoff == "exponential":
        delay = policy.initial_delay * (2 ** (attempt - 1))
    else:
        raise ValueError(f"unknown backoff strategy: {policy.backoff!r}")
    delay = min(max(delay, 0.0), policy.max_delay)
    if policy.jitter and delay > 0:
        delay = min(max(delay * random.uniform(0.75, 1.25), 0.0), policy.max_delay)
    return delay
