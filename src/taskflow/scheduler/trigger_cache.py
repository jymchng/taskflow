"""Bounded cache for trigger objects built from persisted specifications.

Every engine tick rebuilds a schedule's trigger from its JSON-serializable
spec (``build_trigger``), which is pure but not free: parsing a five-field cron
expression allocates frozensets for all five fields on every call. Triggers are
stateless with respect to ``next_fire_time`` (jitter is applied per call, not
stored), so equal specifications can safely share one instance.

The cache key is the canonical, order-independent form of the spec dict plus
the default timezone (the timezone only matters when the spec itself has no
``timezone`` entry). The cache is bounded (LRU) so a long-lived engine cannot
grow without limit.
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import date, datetime
from typing import Any

from taskflow.scheduler.triggers import build_trigger

__all__ = ["TriggerCache", "freeze_spec"]

# Trigger specs whose construction is expensive enough to be worth caching.
_CACHEABLE = frozenset({"cron", "calendar", "composite"})


def freeze_spec(value: Any) -> Any:
    """Canonical hashable form of a trigger spec (dict order independent)."""
    if isinstance(value, dict):
        return tuple(sorted((freeze_spec(k), freeze_spec(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(freeze_spec(v) for v in value)
    if isinstance(value, (set, frozenset)):
        return ("__set__", tuple(sorted(freeze_spec(v) for v in value)))
    if isinstance(value, datetime):
        return ("__dt__", value.isoformat())
    if isinstance(value, date):
        return ("__date__", value.isoformat())
    return value


class TriggerCache:
    """LRU cache of trigger instances keyed by frozen specification."""

    __slots__ = ("_cache", "_hits", "_maxsize", "_misses")

    def __init__(self, maxsize: int = 1024) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        self._maxsize = maxsize
        self._cache: OrderedDict[Any, Any] = OrderedDict()
        self._hits = 0
        self._misses = 0

    @property
    def hits(self) -> int:
        return self._hits

    @property
    def misses(self) -> int:
        return self._misses

    def __len__(self) -> int:
        return len(self._cache)

    def get(self, spec: dict[str, Any], default_timezone: str = "UTC") -> Any:
        """Return the trigger for *spec*, building and caching it on miss."""
        trigger_type = spec.get("type")
        if trigger_type not in _CACHEABLE:
            # Cheap to build (interval / once / event): caching would cost more
            # than constructing the trigger.
            return build_trigger(spec, default_timezone=default_timezone)
        key = (freeze_spec(spec), default_timezone)
        trigger = self._cache.get(key)
        if trigger is not None:
            self._hits += 1
            self._cache.move_to_end(key)
            return trigger
        self._misses += 1
        trigger = build_trigger(spec, default_timezone=default_timezone)
        self._cache[key] = trigger
        if len(self._cache) > self._maxsize:
            self._cache.popitem(last=False)
        return trigger

    def clear(self) -> None:
        self._cache.clear()
