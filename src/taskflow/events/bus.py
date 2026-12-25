"""In-process event bus with typed, wildcard and filtered subscriptions.

The bus is deliberately *best-effort*: it is a notification surface for one
process, not a durable log. Delivery never blocks or breaks the task lifecycle
that emitted the event, and a failing listener is logged and ignored.

Subscription surface
--------------------

``subscribe(handler)``
    Every event.
``subscribe(handler, TaskSucceeded)``
    One exact event type (the historical ``on`` behaviour).
``subscribe(handler, "task.*")``
    Wildcard over the event ``topic`` (also accepts ``*`` and fnmatch globs);
    a pattern may match either the dotted topic or the class name.
``subscribe(handler, where=predicate)``
    Additional predicate filter; a raising predicate is treated as no match.
``subscribe(handler, replay=True)`` / ``replay=5``
    Immediately deliver the buffered history (all, or the most recent N
    matching events) to the new listener before returning.

Every subscription is a :class:`Subscription`: callable (compatible with the
old ``unsubscribe = bus.on(...)`` contract), with ``unsubscribe()`` and
context-manager support.

Handlers may be synchronous functions or async functions (any callable
returning an awaitable). Async handlers are scheduled as independent tasks so
the emitter never waits for them; ``emit_and_wait``/``drain`` exist for tests
and shutdown.

History/replay semantics
-----------------------

* History is a bounded in-process ring buffer (``history_size``, default 256;
  ``0`` disables it). It starts empty when the bus is created and only keeps
  the most recent events.
* Replay is best-effort and synchronous for sync handlers; async handlers are
  scheduled exactly like live delivery. It never touches the durable
  application-event log (use ``ApplicationEventEngine.replay`` for that).
* Replay happens after the listener is registered, so no event emitted later
  is missed; events are replayed oldest-first.
"""

from __future__ import annotations

import asyncio
import fnmatch
import inspect
import logging
from collections import deque
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import TypeVar

from taskflow.events.events import Event

logger = logging.getLogger("taskflow.events")

E = TypeVar("E", bound=Event)
EventHandler = Callable[[Event], "object"]  # sync callable or coroutine function
EventFilter = Callable[[Event], bool]

__all__ = ["EventBus", "Subscription"]


@dataclass(slots=True)
class _Listener:
    handler: EventHandler
    event_type: type[Event] | None = None
    pattern: str | None = None
    where: EventFilter | None = None


class Subscription:
    """Handle for one listener; also an unsubscribe callable/context manager."""

    __slots__ = ("_active", "_bus", "_listener")

    def __init__(self, bus: EventBus, listener: _Listener) -> None:
        self._bus = bus
        self._listener = listener
        self._active = True

    @property
    def active(self) -> bool:
        return self._active

    def unsubscribe(self) -> None:
        if not self._active:
            return
        self._active = False
        self._bus._remove(self._listener)

    # Historical contract: the value returned by ``on``/``subscribe`` is
    # directly callable as an unsubscribe function.
    def __call__(self) -> None:
        self.unsubscribe()

    def __enter__(self) -> Subscription:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.unsubscribe()

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        target = self._listener.pattern or (
            self._listener.event_type.__name__ if self._listener.event_type else "*"
        )
        return f"Subscription({target!r}, active={self._active})"


class EventBus:
    """Dispatches typed events to sync and async listeners.

    Semantics:

    * Listeners are invoked in registration order.
    * Async listeners run as independent tasks; the emitter never blocks on
      them (best-effort delivery).
    * Listener and filter exceptions are logged and never propagate to task
      lifecycle code.
    * ``emit_and_wait`` / ``drain`` exist for tests and graceful shutdown.
    """

    def __init__(self, *, max_pending: int = 10_000, history_size: int = 256) -> None:
        if history_size < 0:
            raise ValueError("history_size cannot be negative")
        self._listeners: list[_Listener] = []
        self._pending: set[asyncio.Task[None]] = set()
        self._max_pending = max_pending
        self._dropped = 0
        self._history: deque[Event] = deque(maxlen=history_size)
        self._history_enabled = history_size > 0

    # ------------------------------------------------------------------ #
    # Subscription
    # ------------------------------------------------------------------ #
    def on(self, event_type: type[E], handler: EventHandler) -> Subscription:
        """Register a handler for one exact event type (legacy spelling)."""
        return self.subscribe(handler, event_type)

    def subscribe(
        self,
        handler: EventHandler,
        event: type[Event] | str | None = None,
        *,
        pattern: str | None = None,
        where: EventFilter | None = None,
        replay: bool | int = False,
    ) -> Subscription:
        """Register *handler* and return a :class:`Subscription`.

        ``event`` may be an event class (exact type) or a wildcard pattern
        (equivalent to ``pattern=...``). ``where`` is an extra predicate.
        ``replay`` delivers buffered history to the new listener: ``True`` for
        everything matching, an integer for the most recent N matches.
        """
        if not callable(handler):
            raise TypeError("event handler must be callable")
        if isinstance(replay, int) and not isinstance(replay, bool) and replay < 0:
            raise ValueError("replay count cannot be negative")

        event_type: type[Event] | None = None
        if isinstance(event, str):
            if pattern is not None:
                raise ValueError("pass either event='pattern' or pattern=..., not both")
            pattern = event
        elif event is not None:
            if not (isinstance(event, type) and issubclass(event, Event)):
                raise TypeError("event must be an Event subclass or a wildcard pattern string")
            event_type = event
        if pattern is not None and not isinstance(pattern, str):
            raise TypeError("pattern must be a string")

        listener = _Listener(handler=handler, event_type=event_type, pattern=pattern, where=where)
        self._listeners.append(listener)
        subscription = Subscription(self, listener)
        if replay:
            limit = None if replay is True else int(replay)
            for buffered in self._matching_history(listener, limit=limit):
                self._dispatch(listener, buffered)
        return subscription

    def unsubscribe(self, target: Subscription | Callable[[], object]) -> None:
        """Unsubscribe a handle (or any callable unsubscribe function)."""
        if isinstance(target, Subscription):
            target.unsubscribe()
            return
        if callable(target):
            target()
            return
        raise TypeError("unsubscribe expects a Subscription or a callable handle")

    def _remove(self, listener: _Listener) -> None:
        try:
            self._listeners.remove(listener)
        except ValueError:  # already gone
            pass

    # ------------------------------------------------------------------ #
    # Emission
    # ------------------------------------------------------------------ #
    def emit(self, event: Event) -> None:
        """Fire-and-forget dispatch (never raises)."""
        self._record(event)
        for listener in list(self._listeners):
            if self._matches(listener, event):
                self._dispatch(listener, event)

    async def emit_and_wait(self, event: Event, *, timeout: float = 5.0) -> None:
        """Dispatch and wait for the resulting handler coroutines (tests/shutdown)."""
        self._record(event)
        pending: list[Coroutine[object, object, None]] = []
        for listener in list(self._listeners):
            if not self._matches(listener, event):
                continue
            try:
                result = listener.handler(event)
            except Exception:
                logger.exception(
                    "event handler %r failed for %s (ignored)", listener.handler, event.name
                )
                continue
            if inspect.isawaitable(result):
                pending.append(self._guard_awaitable(result, listener.handler, event))
        if pending:
            await asyncio.wait_for(
                asyncio.gather(*pending, return_exceptions=True),
                timeout=timeout,
            )

    async def drain(self, *, timeout: float = 5.0) -> None:
        """Wait for all pending async handler tasks to finish."""
        if not self._pending:
            return
        await asyncio.wait_for(
            asyncio.gather(*self._pending, return_exceptions=True), timeout=timeout
        )

    def clear(self) -> None:
        """Remove every listener (history is kept; see :meth:`clear_history`)."""
        self._listeners.clear()

    # ------------------------------------------------------------------ #
    # History / replay
    # ------------------------------------------------------------------ #
    def history(
        self,
        *,
        event_type: type[Event] | None = None,
        pattern: str | None = None,
        limit: int | None = None,
    ) -> list[Event]:
        """Return buffered events (oldest first), optionally filtered/bounded."""
        listener = _Listener(handler=_noop, event_type=event_type, pattern=pattern)
        return self._matching_history(listener, limit=limit)

    def clear_history(self) -> None:
        self._history.clear()

    def _matching_history(self, listener: _Listener, *, limit: int | None) -> list[Event]:
        if not self._history_enabled:
            return []
        matched = [event for event in self._history if self._matches(listener, event)]
        if limit is not None:
            matched = matched[-limit:] if limit else []
        return matched

    def _record(self, event: Event) -> None:
        if self._history_enabled:
            self._history.append(event)

    # ------------------------------------------------------------------ #
    # Matching and delivery
    # ------------------------------------------------------------------ #
    def _matches(self, listener: _Listener, event: Event) -> bool:
        if listener.event_type is not None and type(event) is not listener.event_type:
            return False
        if listener.pattern is not None and not _pattern_matches(listener.pattern, event):
            return False
        if listener.where is not None:
            try:
                return bool(listener.where(event))
            except Exception:
                logger.exception(
                    "event filter %r failed for %s (treated as no match)",
                    listener.where,
                    event.name,
                )
                return False
        return True

    def _dispatch(self, listener: _Listener, event: Event) -> None:
        try:
            result = listener.handler(event)
        except Exception:
            logger.exception(
                "event handler %r failed for %s (ignored)", listener.handler, event.name
            )
            return
        if not inspect.isawaitable(result):
            return
        if len(self._pending) >= self._max_pending:
            self._dropped += 1
            _close_awaitable(result)
            logger.warning("event bus backlog full; dropping handler dispatch for %s", event.name)
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # never break the emitter
            _close_awaitable(result)
            logger.warning("no running event loop; dropping async handler for %s", event.name)
            return
        # Wrap only once a loop is known to exist: a wrapper that is never
        # scheduled would itself be reported as a coroutine never awaited.
        task = loop.create_task(
            self._guard_awaitable(result, listener.handler, event),
            name=f"taskflow-event-{event.name}",
        )
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    @staticmethod
    async def _guard_awaitable(awaitable: object, handler: EventHandler, event: Event) -> None:
        try:
            await awaitable  # type: ignore[misc]
        except Exception:
            logger.exception("async event handler %r failed for %s (ignored)", handler, event.name)

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #
    @property
    def pending_count(self) -> int:
        return len(self._pending)

    @property
    def dropped_count(self) -> int:
        return self._dropped

    @property
    def listener_count(self) -> int:
        return len(self._listeners)

    @property
    def history_size(self) -> int:
        return len(self._history)


def _noop(event: Event) -> None:
    return None


def _close_awaitable(awaitable: object) -> None:
    close = getattr(awaitable, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # pragma: no cover - defensive
            pass


def _pattern_matches(pattern: str, event: Event) -> bool:
    if pattern in ("*", "**"):
        return True
    if fnmatch.fnmatchcase(event.topic, pattern):
        return True
    # Also allow matching the class name directly (e.g. "Task*", "WorkerLost").
    return fnmatch.fnmatchcase(type(event).__name__, pattern)
