"""Metrics abstraction with an in-memory implementation.

``MetricsCollector`` is structural (duck-typed): any object providing
``incr``, ``observe`` and ``gauge`` works — including the optional
Prometheus adapter below. Counters follow PRD 19.2 naming
(``taskflow_tasks_enqueued``, ``taskflow_execution_duration_seconds``, ...).
"""

from __future__ import annotations

import math
from collections import defaultdict
from typing import Any

__all__ = ["InMemoryMetricsCollector", "PrometheusCollector"]

_HISTOGRAM_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0)


class InMemoryMetricsCollector:
    """Thread-safe-enough (single-loop) in-memory collector.

    Useful for tests, the admin API and the CLI. Histograms record bucket
    counts plus min/max/sum, sufficient for p50/p95-style inspection over
    bounded bucket sets (exact quantiles are approximated).
    """

    def __init__(self, *, buckets: tuple[float, ...] = _HISTOGRAM_BUCKETS) -> None:
        self._counters: dict[str, float] = defaultdict(float)
        self._gauges: dict[str, float] = {}
        self._histograms: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"buckets": [0] * len(buckets), "count": 0, "sum": 0.0, "min": math.inf, "max": -math.inf}
        )
        self._buckets = buckets
        self._labels: dict[str, dict[str, str]] = defaultdict(dict)

    # ------------------------------------------------------------------ #
    def incr(self, name: str, value: float = 1, tags: dict[str, str] | None = None) -> None:
        self._counters[_key(name, tags)] += value

    def gauge(self, name: str, value: float, tags: dict[str, str] | None = None) -> None:
        self._gauges[_key(name, tags)] = value

    def observe(self, name: str, value: float, tags: dict[str, str] | None = None) -> None:
        histogram = self._histograms[_key(name, tags)]
        histogram["count"] += 1
        histogram["sum"] += value
        histogram["min"] = min(histogram["min"], value)
        histogram["max"] = max(histogram["max"], value)
        for index, bound in enumerate(self._buckets):
            if value <= bound:
                histogram["buckets"][index] += 1
                break
        else:
            histogram["buckets"][-1] += 1

    # ------------------------------------------------------------------ #
    def snapshot(self) -> dict[str, Any]:
        return {
            "counters": dict(self._counters),
            "gauges": dict(self._gauges),
            "histograms": {
                name: {
                    **data,
                    "min": None if data["min"] is math.inf else data["min"],
                    "max": None if data["max"] is -math.inf else data["max"],
                    "mean": data["sum"] / data["count"] if data["count"] else None,
                }
                for name, data in self._histograms.items()
            },
        }

    def counter_value(self, name: str, tags: dict[str, str] | None = None) -> float:
        return self._counters.get(_key(name, tags), 0.0)

    def reset(self) -> None:
        self._counters.clear()
        self._gauges.clear()
        self._histograms.clear()


class PrometheusCollector:
    """Optional Prometheus adapter (requires ``aiotaskflow[metrics]``).

    Counters and histograms are created lazily from observed names. Use
    :meth:`serve` to start the exposition HTTP server (runs an explicit,
    documented background thread from ``prometheus_client``).
    """

    def __init__(self) -> None:
        try:
            from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram
        except ImportError as exc:
            raise ImportError(
                "PrometheusCollector requires prometheus-client: pip install aiotaskflow[metrics]"
            ) from exc
        self._registry = CollectorRegistry()
        self._counter_cls = Counter
        self._gauge_cls = Gauge
        self._histogram_cls = Histogram
        self._counters: dict[str, Any] = {}
        self._gauges: dict[str, Any] = {}
        self._histograms: dict[str, Any] = {}

    def _label_names(self, tags: dict[str, str] | None) -> tuple[str, ...]:
        return tuple(sorted(tags)) if tags else ()

    def incr(self, name: str, value: float = 1, tags: dict[str, str] | None = None) -> None:
        counter = self._counters.get(name)
        if counter is None:
            counter = self._counter_cls(name, name, self._label_names(tags), registry=self._registry)
            self._counters[name] = counter
        if tags:
            counter.labels(**tags).inc(value)
        else:
            counter.inc(value)

    def gauge(self, name: str, value: float, tags: dict[str, str] | None = None) -> None:
        gauge = self._gauges.get(name)
        if gauge is None:
            gauge = self._gauge_cls(name, name, self._label_names(tags), registry=self._registry)
            self._gauges[name] = gauge
        if tags:
            gauge.labels(**tags).set(value)
        else:
            gauge.set(value)

    def observe(self, name: str, value: float, tags: dict[str, str] | None = None) -> None:
        histogram = self._histograms.get(name)
        if histogram is None:
            histogram = self._histogram_cls(name, name, self._label_names(tags), registry=self._registry)
            self._histograms[name] = histogram
        if tags:
            histogram.labels(**tags).observe(value)
        else:
            histogram.observe(value)

    def serve(self, port: int = 9100, addr: str = "0.0.0.0") -> None:
        """Start the exposition server (explicit; one documented thread)."""
        from prometheus_client import start_http_server

        start_http_server(port, addr=addr, registry=self._registry)


def _key(name: str, tags: dict[str, str] | None) -> str:
    if not tags:
        return name
    label_text = ",".join(f"{k}={v}" for k, v in sorted(tags.items()))
    return f"{name}{{{label_text}}}"
