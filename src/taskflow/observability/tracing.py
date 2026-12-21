"""Optional OpenTelemetry tracing integration.

Without ``opentelemetry-api`` installed, every helper below degrades to a
no-op so applications can enable tracing unconditionally. Trace context is
propagated across task boundaries through message headers
(``traceparent``/``tracestate``).
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator, Mapping
from typing import Any

from taskflow.core.messages import Headers

logger = logging.getLogger("taskflow.tracing")

__all__ = ["TracingHelper", "tracing_enabled"]


def tracing_enabled() -> bool:
    try:
        import opentelemetry.trace  # noqa: F401
    except ImportError:
        return False
    return True


class TracingHelper:
    """Thin wrapper around the OTel API (no-op when it is absent)."""

    def __init__(self, *, service_name: str = "taskflow") -> None:
        self._tracer: Any = None
        self._enabled = tracing_enabled()
        self._service_name = service_name
        if self._enabled:
            from opentelemetry import trace
            from opentelemetry.trace import SpanKind

            self._trace = trace
            self._SpanKind = SpanKind
            try:
                from opentelemetry.sdk.resources import Resource
                resource = Resource.create({"service.name": service_name})
                self._tracer = trace.get_tracer("taskflow", "0.1.0", resource)
            except Exception:  # pragma: no cover - API-only installs
                self._tracer = trace.get_tracer("taskflow")

    @property
    def enabled(self) -> bool:
        return self._enabled

    @contextlib.contextmanager
    def span(
        self,
        name: str,
        *,
        attributes: dict[str, Any] | None = None,
        kind: str = "internal",
    ) -> Iterator[Any]:
        if not self._enabled or self._tracer is None:
            yield None
            return
        span_kind = getattr(self._SpanKind, kind.upper(), self._SpanKind.INTERNAL)
        with self._tracer.start_as_current_span(name, kind=span_kind) as span:
            for key, value in (attributes or {}).items():
                try:
                    span.set_attribute(key, value)
                except Exception:  # pragma: no cover - bad attribute types
                    logger.debug("failed to set span attribute %s", key)
            yield span

    # -- cross-task context propagation ---------------------------------
    def inject(self, headers: dict[str, str]) -> None:
        """Inject the current trace context into message headers."""
        if not self._enabled:
            return
        try:
            from opentelemetry.propagate import inject

            carrier: dict[str, str] = {}
            inject(carrier)
            for key, value in carrier.items():
                headers.setdefault(key, value)
        except Exception:  # pragma: no cover
            logger.debug("trace injection failed", exc_info=True)

    def extract(self, headers: Mapping[str, str]) -> Any:
        """Extract a remote parent span context from message headers."""
        if not self._enabled:
            return None
        try:
            from opentelemetry.propagate import extract

            carrier = {k: v for k, v in headers.items() if k.lower() in (Headers.TRACEPARENT, Headers.TRACE_STATE)}
            return extract(carrier)
        except Exception:  # pragma: no cover
            logger.debug("trace extraction failed", exc_info=True)
            return None

    @contextlib.contextmanager
    def task_span(self, task_name: str, invocation_id: str, headers: Mapping[str, str]) -> Iterator[Any]:
        """Span around task execution, linked to the producer's context."""
        if not self._enabled or self._tracer is None:
            yield None
            return
        parent = self.extract(headers)
        try:
            from opentelemetry.trace import NonRecordingSpan, SpanKind, set_span_in_context

            context = set_span_in_context(NonRecordingSpan(parent)) if parent is not None else None
            with self._tracer.start_as_current_span(
                f"task.{task_name}", context=context, kind=SpanKind.CONSUMER
            ) as span:
                span.set_attribute("taskflow.invocation_id", invocation_id)
                span.set_attribute("taskflow.task", task_name)
                yield span
        except Exception:  # pragma: no cover
            yield None
