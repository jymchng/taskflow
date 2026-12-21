"""Health checks: readiness and liveness for every subsystem."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from typing import Any

__all__ = ["HealthRegistry"]

Check = Callable[[], Awaitable[dict[str, Any]]]


class HealthRegistry:
    """Aggregates async health checks per component.

    * ``liveness`` — is the process alive and its engine loop advancing?
    * ``readiness`` — can we serve work (backends reachable)?
    """

    def __init__(self) -> None:
        self._checks: dict[str, Check] = {}

    def register(self, name: str, check: Check) -> None:
        self._checks[name] = check

    def unregister(self, name: str) -> None:
        self._checks.pop(name, None)

    async def overall(self, *, mode: str = "readiness") -> dict[str, Any]:
        started = time.monotonic()
        results: dict[str, Any] = {}
        healthy = True
        for name, check in self._checks.items():
            try:
                result = await check()
            except Exception as exc:
                result = {"healthy": False, "error": f"{type(exc).__name__}: {exc}"}
            results[name] = result
            if not result.get("healthy", False):
                healthy = False
        return {
            "healthy": healthy,
            "mode": mode,
            "duration_s": time.monotonic() - started,
            "checks": results,
        }
