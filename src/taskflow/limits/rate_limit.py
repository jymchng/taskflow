"""Rate limiting algorithms and error types.

The algorithms run on backend coordination primitives (see
``limits.concurrency.LimitsEnforcer``); this module hosts the error type and
spec helpers so applications can build custom grouping strategies.
"""

from __future__ import annotations

from taskflow.core.task import RateLimitSpec
from taskflow.exceptions import RateLimitExceededError

__all__ = ["RateLimitExceededError", "RateLimitSpec"]

_ = RateLimitSpec
