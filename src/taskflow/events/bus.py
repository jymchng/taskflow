"""In-process asynchronous event bus."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TypeVar

from taskflow.events.events import Event

logger = logging.getLogger("taskflow.events")

E = TypeVar("E", bound=Event)
EventHandler = Callable[[E], "object"]  # sync callable or coroutine function

__all__ = ["EventBus"]


class EventBus:
    """Dispatches events to registered handlers.

    Semantics:

    * Handlers are invoked in registration order for the exact event type.
    * Async handlers run as independent tasks; the emitter never blocks on
      them (best-effort delivery).
    * Handler exceptions are logged and never propagate to task lifecycle
      code.
    * ``emit_and_wait`` / ``drain`` exist for tests and graceful shutdown.
    """

    def __init__(self, *, max_pending: int = 10_000) -> None:
        self._handlers: dict[type[Event], list[EventHandler]] = {}
        self._pending: set[asyncio.Task[None]] = set()
        self._max_pending = max_pending
        self._dropped = 0

    def on(self, event_type: type[E], handler: EventHandler) -> Callable[[], None]:
        """Register a handler; returns an unsubscribe callable."""
        self._handlers.setdefault(event_type, []).append(handler)
        return self._make_unsubscriber(event_type, handler)

    def _make_unsubscriber(self, event_type: type[E], handler: EventHandler) -> Callable[[], None]:
        def unsubscribe() -> None:
            handlers = self._handlers.get(event_type, [])
            if handler in handlers:
                handlers.remove(handler)

        return unsubscribe

    def emit(self, event: Event) -> None:
        """Fire-and-forget dispatch (never raises)."""
        handlers = self._handlers.get(type(event))
        if not handlers:
            return
        for handler in list(handlers):
            if asyncio.iscoroutinefunction(handler):
                if len(self._pending) >= self._max_pending:
                    self._dropped += 1
                    logger.warning("event bus backlog full; dropping handler dispatch for %s", event.name)
                    continue
                task = asyncio.create_task(
                    self._run_async(handler, event), name=f"taskflow-event-{event.name}"
                )
                self._pending.add(task)
                task.add_done_callback(self._pending.discard)
            else:
                try:
                    handler(event)
                except Exception:
                    logger.exception("event handler %r failed for %s (ignored)", handler, event.name)

    async def emit_and_wait(self, event: Event, *, timeout: float = 5.0) -> None:
        """Dispatch and wait for the resulting handler tasks (tests/shutdown)."""
        handlers = self._handlers.get(type(event))
        if not handlers:
            return
        results = []
        for handler in list(handlers):
            if asyncio.iscoroutinefunction(handler):
                results.append(self._run_async(handler, event))
            else:
                try:
                    handler(event)
                except Exception:
                    logger.exception("event handler %r failed for %s (ignored)", handler, event.name)
        if results:
            await asyncio.wait_for(asyncio.gather(*results, return_exceptions=True), timeout=timeout)

    async def drain(self, *, timeout: float = 5.0) -> None:
        """Wait for all pending async handler tasks to finish."""
        if not self._pending:
            return
        await asyncio.wait_for(asyncio.gather(*self._pending, return_exceptions=True), timeout=timeout)

    def clear(self) -> None:
        self._handlers.clear()

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    @property
    def dropped_count(self) -> int:
        return self._dropped

    @staticmethod
    async def _run_async(handler: EventHandler, event: Event) -> None:
        try:
            result = handler(event)
            if hasattr(result, "__await__"):
                await result
        except Exception:
            logger.exception("async event handler %r failed for %s (ignored)", handler, event.name)
