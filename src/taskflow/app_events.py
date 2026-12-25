"""Application event engine: event-driven execution beyond lifecycle events.

Distinct from :mod:`taskflow.events` (best-effort internal notifications), the
application event layer is a durable, replayable event log with routed
handlers (PRD 7):

* ``@event_handler("customer.created")`` registers a handler (decorators are
  factories — parentheses mandatory).
* Emitted events are **persisted** when the persistence backend supports the
  event log (all four built-in backends do), forming an append-only stream.
* Delivery is **at-least-once**: a failing handler is retried up to its
  ``retries`` budget; a handler that exhausts its budget leaves the event
  marked dead-lettered (inspectable, replayable — EVT-006).
* ``dedup=True`` handlers use stable event ids + backend bookkeeping so a
  redelivered event is processed at most once per consumer (EVT-005).
* Replay re-dispatches persisted events (by type/range) with a dry-run mode;
  every replay is audited (EVT-004).

Event-triggered schedules (``EventTrigger``) subscribe through the same
engine: emitting an event also fires matching schedules via the scheduler
engine.
"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from taskflow._utils import new_id, to_utc, utcnow
from taskflow.exceptions import ConfigurationError, TaskflowError
from taskflow.persistence.models import AuditRecord, EventRecord

logger = logging.getLogger("taskflow.app_events")

__all__ = ["AppHandlerSpec", "ApplicationEvent", "EventDeliveryError", "event_handler"]


@dataclass(frozen=True, slots=True)
class ApplicationEvent:
    """An application-level event (durable, routed, replayable)."""

    event_type: str
    payload: Mapping[str, Any] = field(default_factory=dict)
    event_id: str = ""
    occurred_at: datetime | None = None
    tenant: str | None = None
    attributes: Mapping[str, Any] = field(default_factory=dict)
    version: int = 1
    source: str = "application"
    correlation_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.event_type, str) or not self.event_type.strip():
            raise ValueError("event_type must be a non-empty string")
        if not self.event_id:
            object.__setattr__(self, "event_id", new_id("evt"))
        if self.occurred_at is None:
            object.__setattr__(self, "occurred_at", utcnow())

    def to_record(self) -> EventRecord:
        import json

        return EventRecord(
            id=self.event_id,
            event_type=self.event_type,
            payload_json=json.dumps(dict(self.payload), default=str),
            attributes_json=json.dumps(dict(self.attributes), default=str),
            occurred_at=to_utc(self.occurred_at) if self.occurred_at else utcnow(),
            source=self.source,
            tenant=self.tenant,
            version=self.version,
            correlation_id=self.correlation_id,
        )

    @classmethod
    def from_record(cls, record: EventRecord) -> ApplicationEvent:
        import json

        return cls(
            event_type=record.event_type,
            payload=json.loads(record.payload_json or "{}"),
            event_id=record.id,
            occurred_at=record.occurred_at,
            tenant=record.tenant,
            attributes=json.loads(record.attributes_json or "{}"),
            version=record.version,
            source=record.source,
            correlation_id=record.correlation_id,
        )


@dataclass(frozen=True, slots=True)
class AppHandlerSpec:
    """Registration metadata for one event handler."""

    event_type: str
    dedup: bool = False
    retries: int = 0
    dead_letter: bool = True
    name: str | None = None

    @property
    def consumer_id(self) -> str:
        """Identity under which consumed events are recorded for ``dedup``.

        It is persisted, so changing how it is derived would make handlers
        process already consumed events again.
        """
        return self.name or self.event_type


def event_handler(
    event_type: str,
    *,
    name: str | None = None,
    dedup: bool = False,
    retries: int = 0,
    dead_letter: bool = True,
) -> Callable[[Any], Any]:
    """Register a callable as an application event handler.

    Decorator factory — parentheses are mandatory (``@event_handler("x")``);
    bare application raises ``TypeError`` because all arguments are
    keyword-only after ``event_type``.

    Example::

        @event_handler("customer.created", dedup=True)
        async def send_welcome(event: ApplicationEvent) -> None: ...

    ``dedup`` records each consumed event under ``name``, or under the event
    type when no name is given. Give every handler its own ``name`` when an
    event type has more than one ``dedup`` handler.
    """
    if not isinstance(event_type, str) or not event_type.strip():
        raise ValueError("event_handler() requires a non-empty event_type string")
    if retries < 0:
        raise ValueError("retries cannot be negative")
    spec = AppHandlerSpec(
        event_type=event_type,
        dedup=dedup,
        retries=retries,
        dead_letter=dead_letter,
        name=name,
    )

    def decorator(fn: Any) -> Any:
        if not callable(fn):
            raise TypeError(
                "taskflow decorators must be applied to callables; "
                "invoke the decorator with parentheses, e.g. @event_handler('x')"
            )
        existing: list[AppHandlerSpec] = list(getattr(fn, "__taskflow_app_handlers__", ()))
        existing.append(spec)
        fn.__taskflow_app_handlers__ = existing  # type: ignore[attr-defined]
        return fn

    return decorator


class EventDeliveryError(TaskflowError):
    """A handler exhausted its retry budget for one event."""


class ApplicationEventEngine:
    """Persists, routes, retries and replays application events."""

    def __init__(self, scheduler: Any) -> None:
        self._scheduler = scheduler
        self._handlers: list[tuple[AppHandlerSpec, Callable[[Any], Any]]] = []

    # ------------------------------------------------------------------ #
    def register(self, fn: Any, *, spec: AppHandlerSpec | None = None) -> Callable[[], None]:
        """Register a handler (explicitly or via ``@event_handler`` metadata).

        Raises :class:`ConfigurationError` when another ``dedup`` handler of the
        same event type has the same identity: only one of them would run.
        """
        specs = [spec] if spec is not None else list(getattr(fn, "__taskflow_app_handlers__", ()))
        if not specs:
            raise TaskflowError(
                f"{fn!r} has no event_handler metadata; decorate it with @event_handler(...)"
            )
        for spec_item in specs:
            self._reject_shared_identity(spec_item, fn)
        unsubscribers: list[Callable[[], None]] = []

        def make_unsubscriber(spec: AppHandlerSpec, handler: Callable[[Any], Any]) -> Callable[[], None]:
            def unsubscribe() -> None:
                try:
                    self._handlers.remove((spec, handler))
                except ValueError:
                    pass

            return unsubscribe

        for spec_item in specs:
            self._handlers.append((spec_item, fn))
            unsubscribers.append(make_unsubscriber(spec_item, fn))

        def unsubscribe_all() -> None:
            for unsubscribe in unsubscribers:
                unsubscribe()

        return unsubscribe_all

    def _reject_shared_identity(self, spec: AppHandlerSpec, fn: Any) -> None:
        if not spec.dedup:
            return
        for other, other_fn in self._handlers:
            if (
                other.dedup
                and other.event_type == spec.event_type
                and other.consumer_id == spec.consumer_id
                and other_fn != fn
            ):
                first, second = (getattr(f, "__name__", repr(f)) for f in (other_fn, fn))
                raise ConfigurationError(
                    f"dedup handlers {first!r} and {second!r} for event type "
                    f"{spec.event_type!r} share the consumer identity {spec.consumer_id!r}, "
                    "so only one of them would receive each event; give each its own name=...",
                    context={"event_type": spec.event_type, "consumer": spec.consumer_id},
                )

    def registered_handlers(self) -> list[dict[str, Any]]:
        return [
            {
                "event_type": spec.event_type,
                "name": spec.name or getattr(fn, "__name__", repr(fn)),
                "dedup": spec.dedup,
                "retries": spec.retries,
                "dead_letter": spec.dead_letter,
            }
            for spec, fn in self._handlers
        ]

    def clear(self) -> None:
        self._handlers.clear()

    # ------------------------------------------------------------------ #
    async def emit(self, event: ApplicationEvent) -> ApplicationEvent:
        """Persist (when supported) and dispatch one event.

        Steps: (1) append to the durable log; (2) fire matching
        event-triggered schedules via the scheduler engine; (3) dispatch to
        matching handlers at-least-once with retries. Handler failures never
        propagate to the emitter — they dead-letter the event.
        """
        append = getattr(self._scheduler.persistence, "append_event", None)
        if append is not None:
            await append(event.to_record())
        # Event-driven schedules (EventTrigger) — fire synchronously so
        # scheduling decisions observe the event in order.
        engine = getattr(self._scheduler, "_engine", None)
        if engine is not None and hasattr(engine, "handle_application_event"):
            try:
                await engine.handle_application_event(event.event_type)
            except Exception:
                logger.exception("event-triggered schedule handling failed for %s", event.event_type)
        await self._dispatch(event)
        return event

    async def _dispatch(self, event: ApplicationEvent) -> int:
        delivered = 0
        for spec, fn in list(self._handlers):
            if not _event_type_matches(spec.event_type, event.event_type):
                continue
            try:
                await self._deliver(event, spec, fn)
                delivered += 1
            except EventDeliveryError as exc:
                logger.error("event %s handler %r failed permanently: %s", event.event_id, spec.name or fn, exc)
                if spec.dead_letter:
                    await self._dead_letter_event(event, exc)
            except Exception as exc:  # defensive: never break the emitter
                logger.exception("unexpected error dispatching event %s", event.event_id)
                if spec.dead_letter:
                    await self._dead_letter_event(event, EventDeliveryError(str(exc)))
        return delivered

    async def _deliver(self, event: ApplicationEvent, spec: AppHandlerSpec, fn: Any) -> None:
        persistence = self._scheduler.persistence
        consumer = spec.consumer_id or getattr(fn, "__name__", "handler")
        if spec.dedup:
            mark = getattr(persistence, "mark_event_consumed", None)
            if mark is not None:
                first_time = await mark(consumer, event.event_id)
                if not first_time:
                    logger.debug("event %s already consumed by %s; skipping", event.event_id, consumer)
                    return
        attempts = 0
        last_error: BaseException | None = None
        while attempts <= spec.retries:
            attempts += 1
            try:
                result = fn(event)
                if inspect.isawaitable(result):
                    await result
                return
            except Exception as exc:
                last_error = exc
                if attempts <= spec.retries:
                    await _backoff(attempts)
        raise EventDeliveryError(
            f"handler {consumer!r} failed {attempts} attempt(s) for event "
            f"{event.event_id}: {last_error!r}"
        )

    async def _dead_letter_event(self, event: ApplicationEvent, error: Exception) -> None:
        update = getattr(self._scheduler.persistence, "append_event", None)
        if update is None:
            return
        record = event.to_record()
        record.dead_letter = True
        record.delivery_error = str(error)
        try:
            await update(record)
        except Exception:
            logger.exception("failed to persist dead-letter state for event %s", event.event_id)

    # ------------------------------------------------------------------ #
    async def list_events(
        self,
        *,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        dead_letter: bool | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Any:
        lister = getattr(self._scheduler.persistence, "list_events", None)
        if lister is None:
            from taskflow.persistence.protocols import Page

            return Page(items=[], total=0, offset=0, limit=limit)
        return await lister(
            event_type=event_type,
            since=to_utc(since) if since else None,
            until=to_utc(until) if until else None,
            dead_letter=dead_letter,
            limit=limit,
            offset=offset,
        )

    async def replay(
        self,
        *,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        dry_run: bool = False,
        destination: str | None = None,
        actor: str = "api",
        limit: int = 100,
    ) -> dict[str, Any]:
        """Replay persisted events (single/range/by-type; PRD 7.5).

        ``dry_run=True`` reports what would replay without dispatching.
        ``destination`` routes the replay into an isolated consumer name so
        dedup bookkeeping does not suppress redelivery to the same handlers.
        Every replay (including dry runs) is audited (EVT-004).
        """
        page = await self.list_events(
            event_type=event_type,
            since=since,
            until=until,
            dead_letter=False,
            limit=limit,
        )
        events = [ApplicationEvent.from_record(record) for record in page.items]
        if dry_run:
            plan = [
                {
                    "event_id": e.event_id,
                    "event_type": e.event_type,
                    "matched_handlers": self._matched_handlers(e),
                }
                for e in events
            ]
            await self._audit_replay(plan, dry_run=True, actor=actor, destination=destination)
            return {"dry_run": True, "matched": len(events), "events": plan}
        delivered = 0
        for event in events:
            if destination is not None:
                delivered += await self._dispatch_as(event, destination)
            else:
                delivered += await self._dispatch(event)
        await self._audit_replay(
            [e.event_id for e in events],
            dry_run=False,
            actor=actor,
            destination=destination,
        )
        return {"dry_run": False, "matched": len(events), "delivered": delivered}

    def _matched_handlers(self, event: ApplicationEvent) -> list[str]:
        return [
            spec.name or str(getattr(fn, "__name__", repr(fn)))
            for spec, fn in self._handlers
            if _event_type_matches(spec.event_type, event.event_type)
        ]

    async def _dispatch_as(self, event: ApplicationEvent, consumer_prefix: str) -> int:
        delivered = 0
        for spec, fn in list(self._handlers):
            if not _event_type_matches(spec.event_type, event.event_type):
                continue
            isolated = AppHandlerSpec(
                event_type=spec.event_type,
                dedup=spec.dedup,
                retries=spec.retries,
                dead_letter=spec.dead_letter,
                name=f"{consumer_prefix}:{spec.name or getattr(fn, '__name__', 'handler')}",
            )
            try:
                await self._deliver(event, isolated, fn)
                delivered += 1
            except EventDeliveryError:
                if spec.dead_letter:
                    await self._dead_letter_event(event, EventDeliveryError(f"replay to {isolated.consumer_id}"))
        return delivered

    async def _audit_replay(
        self, details: Any, *, dry_run: bool, actor: str, destination: str | None
    ) -> None:
        append = getattr(self._scheduler.persistence, "append_audit", None)
        if append is None:
            return
        try:
            await append(
                AuditRecord(
                    id=new_id("aud"),
                    at=utcnow(),
                    actor=actor,
                    action="events.replay",
                    target_type="event_log",
                    target_id=destination or "all",
                    details={"dry_run": dry_run, "destination": destination},
                )
            )
        except Exception:
            logger.debug("replay audit write failed", exc_info=True)


def _event_type_matches(pattern: str, event_type: str) -> bool:
    from taskflow.scheduler.event_trigger import event_type_matches as _match

    return _match(pattern, event_type)


async def _backoff(attempt: int) -> None:
    import asyncio

    await asyncio.sleep(min(0.05 * (2 ** (attempt - 1)), 1.0))
