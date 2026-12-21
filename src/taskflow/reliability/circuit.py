"""Circuit breakers for repeatedly failing downstream dependencies (PRD 8.3).

State machine::

    CLOSED --(failures >= failure_threshold)--> OPEN
    OPEN   --(now >= opened_at + recovery_timeout)--> HALF_OPEN
    HALF_OPEN --(successes >= success_threshold)--> CLOSED
    HALF_OPEN --(any failure)--> OPEN

The breaker is usable standalone (``await breaker.execute(fn)``) and is
integrated with task execution via ``TaskDefinition.circuit_breaker``. State
is process-local and thread-of-loop safe: breakers are keyed by name in a
shared registry so several tasks referencing one dependency share a breaker.

Scope honesty (documented, not hidden): breaker state is per-process. A
distributed breaker over backend coordination primitives is a roadmap item;
the class isolates all state transitions behind small methods so a backend
implementation can replace them later.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from enum import Enum
from typing import Any

__all__ = ["CircuitBreaker", "CircuitBreakerRegistry", "CircuitOpenError", "CircuitState"]


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpenError(RuntimeError):
    """The circuit is open: the call was rejected without executing."""

    def __init__(self, name: str, retry_after: float) -> None:
        super().__init__(
            f"circuit {name!r} is open; retry after ~{retry_after:.1f}s"
        )
        self.name = name
        self.retry_after = retry_after


class CircuitBreaker:
    """In-process circuit breaker with explicit, testable state transitions."""

    def __init__(
        self,
        name: str,
        *,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        success_threshold: int = 2,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if recovery_timeout <= 0:
            raise ValueError("recovery_timeout must be positive")
        if success_threshold < 1:
            raise ValueError("success_threshold must be >= 1")
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.success_threshold = success_threshold
        self._monotonic = clock or time.monotonic
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._consecutive_successes = 0
        self._opened_at: float | None = None
        # Guards the half-open probe: one in-flight probe at a time.
        self._probe_lock = asyncio.Lock()

    # ------------------------------------------------------------------ #
    @property
    def state(self) -> CircuitState:
        if self._state is CircuitState.OPEN and self._opened_at is not None:
            if self._monotonic() - self._opened_at >= self.recovery_timeout:
                # Lazily transition to half-open on observation.
                self._state = CircuitState.HALF_OPEN
                self._consecutive_successes = 0
        return self._state

    @property
    def failure_count(self) -> int:
        return self._consecutive_failures

    def retry_after(self) -> float:
        if self._opened_at is None:
            return 0.0
        return max(0.0, self.recovery_timeout - (self._monotonic() - self._opened_at))

    def allow_attempt(self) -> bool:
        """Whether a call may proceed right now (without side effects)."""
        state = self.state
        if state is CircuitState.CLOSED:
            return True
        if state is CircuitState.OPEN:
            return False
        return not self._probe_lock.locked()  # half-open: one probe at a time

    def record_success(self) -> None:
        state = self.state
        self._consecutive_failures = 0
        if state is CircuitState.HALF_OPEN:
            self._consecutive_successes += 1
            if self._consecutive_successes >= self.success_threshold:
                self._close()
        elif state is CircuitState.CLOSED:
            self._consecutive_successes = 0

    def record_failure(self) -> None:
        state = self.state
        self._consecutive_successes = 0
        if state is CircuitState.HALF_OPEN:
            self._trip()
            return
        self._consecutive_failures += 1
        if self._consecutive_failures >= self.failure_threshold:
            self._trip()

    def _trip(self) -> None:
        self._state = CircuitState.OPEN
        self._opened_at = self._monotonic()
        self._consecutive_failures = 0

    def _close(self) -> None:
        self._state = CircuitState.CLOSED
        self._opened_at = None
        self._consecutive_failures = 0
        self._consecutive_successes = 0

    # ------------------------------------------------------------------ #
    async def execute(
        self, fn: Callable[..., Any] | Awaitable[Any], *args: Any, **kwargs: Any
    ) -> Any:
        """Run *fn* under the breaker.

        Raises :class:`CircuitOpenError` without calling *fn* while open.
        """
        state = self.state
        if state is CircuitState.OPEN:
            raise CircuitOpenError(self.name, self.retry_after())
        if state is CircuitState.HALF_OPEN:
            if self._probe_lock.locked():
                raise CircuitOpenError(self.name, self.retry_after())
            async with self._probe_lock:
                return await self._run(fn, args, kwargs)
        return await self._run(fn, args, kwargs)

    async def _run(self, fn: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        try:
            result = fn(*args, **kwargs)
            if hasattr(result, "__await__"):
                result = await result
        except BaseException:
            self.record_failure()
            raise
        self.record_success()
        return result

    def reset(self) -> None:
        self._close()

    def __repr__(self) -> str:
        return f"CircuitBreaker({self.name!r}, state={self.state.value})"


class CircuitBreakerRegistry:
    """Process-wide breaker registry keyed by name (shared across tasks)."""

    def __init__(self) -> None:
        self._breakers: dict[str, CircuitBreaker] = {}

    def get(self, name: str, *, config: Any | None = None) -> CircuitBreaker:
        breaker = self._breakers.get(name)
        if breaker is None:
            kwargs: dict[str, Any] = {}
            if config is not None:
                kwargs = {
                    "failure_threshold": config.failure_threshold,
                    "recovery_timeout": config.recovery_timeout,
                    "success_threshold": config.success_threshold,
                }
            breaker = CircuitBreaker(name, **kwargs)
            self._breakers[name] = breaker
        return breaker

    def snapshot(self) -> dict[str, dict[str, Any]]:
        return {
            name: {
                "state": breaker.state.value,
                "consecutive_failures": breaker.failure_count,
                "retry_after": breaker.retry_after(),
            }
            for name, breaker in self._breakers.items()
        }
