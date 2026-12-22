"""NotificationService: route taskflow events to channel adapters.

The service subscribes to the in-process :class:`~taskflow.events.bus.EventBus`
(or any object with the same ``on(event_type, handler)`` shape), renders a
template, resolves the target channels from routing rules and delivers with
bounded retries, exponential backoff, a per-attempt timeout and deduplication.
Every channel is isolated: one failing adapter never prevents the others from
delivering, and nothing propagates back into task lifecycle code.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import fields, is_dataclass, replace
from typing import Any, Protocol, runtime_checkable

from taskflow.notifications.discord import DiscordNotifier
from taskflow.notifications.email import EmailNotifier
from taskflow.notifications.protocols import (
    DeliveryResult,
    Notification,
    Notifier,
)
from taskflow.notifications.settings import (
    DEFAULT_ROUTING,
    NotificationSettings,
    RoutingRule,
)
from taskflow.notifications.telegram import TelegramNotifier
from taskflow.notifications.templates import (
    DEFAULT_TEMPLATES,
    NotificationTemplate,
    render_notification,
)

__all__ = [
    "EventSource",
    "NotificationService",
    "build_notifiers",
    "resolve_channels",
]

_logger = logging.getLogger("taskflow.notifications")


@runtime_checkable
class EventSource(Protocol):
    """Anything with the :class:`~taskflow.events.bus.EventBus` shape."""

    def on(
        self, event_type: type[Any], handler: Any
    ) -> Callable[[], None]: ...


def resolve_channels(
    rules: Sequence[RoutingRule], event: str, severity: str
) -> tuple[str, ...]:
    """First matching rule wins; no match means no channels."""
    for rule in rules:
        if rule.matches(event, severity):
            return rule.channels
    return ()


def build_notifiers(settings: NotificationSettings) -> dict[str, Notifier]:
    """Construct the channel adapters enabled by *settings*."""
    notifiers: dict[str, Notifier] = {}
    if settings.discord_webhook_url:
        notifiers["discord"] = DiscordNotifier(
            settings.discord_webhook_url, timeout=settings.attempt_timeout
        )
    if settings.email_smtp_host:
        notifiers["email"] = EmailNotifier(
            host=settings.email_smtp_host,
            port=settings.email_smtp_port,
            sender=settings.email_from,
            recipients=settings.email_to,
            username=settings.email_username or None,
            password=settings.email_password or None,
            use_ssl=settings.email_use_ssl,
            starttls=settings.email_starttls,
            timeout=settings.attempt_timeout,
        )
    if settings.telegram_bot_token and settings.telegram_chat_id:
        notifiers["telegram"] = TelegramNotifier(
            settings.telegram_bot_token,
            settings.telegram_chat_id,
            timeout=settings.attempt_timeout,
        )
    return notifiers


class NotificationService:
    """Render, route, deduplicate and deliver taskflow event notifications."""

    def __init__(
        self,
        notifiers: Iterable[Notifier] | Mapping[str, Notifier],
        *,
        rules: Sequence[RoutingRule] | None = None,
        templates: Mapping[str, NotificationTemplate] | None = None,
        max_attempts: int = 3,
        retry_base_delay: float = 0.5,
        retry_max_delay: float = 10.0,
        attempt_timeout: float = 10.0,
        log_capacity: int = 100,
        dedup_window: float = 300.0,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        clock: Callable[[], float] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if retry_base_delay < 0:
            raise ValueError("retry_base_delay must be >= 0")
        if retry_max_delay < retry_base_delay:
            raise ValueError("retry_max_delay must be >= retry_base_delay")
        if attempt_timeout <= 0:
            raise ValueError("attempt_timeout must be > 0")
        if log_capacity < 1:
            raise ValueError("log_capacity must be >= 1")
        if dedup_window < 0:
            raise ValueError("dedup_window must be >= 0")
        items = notifiers.items() if isinstance(notifiers, Mapping) else ((n.name, n) for n in notifiers)
        self._notifiers: dict[str, Notifier] = {}
        for name, notifier in items:
            if name in self._notifiers:
                raise ValueError(f"duplicate notifier name: {name!r}")
            self._notifiers[name] = notifier
        self._rules: tuple[RoutingRule, ...] = tuple(rules) if rules is not None else DEFAULT_ROUTING
        self._templates: dict[str, NotificationTemplate] = dict(
            templates if templates is not None else DEFAULT_TEMPLATES
        )
        self._max_attempts = max_attempts
        self._retry_base_delay = retry_base_delay
        self._retry_max_delay = retry_max_delay
        self._attempt_timeout = attempt_timeout
        self._log: deque[DeliveryResult] = deque(maxlen=log_capacity)
        self._dedup_window = dedup_window
        self._seen: dict[str, float] = {}
        self._sleep = sleep or asyncio.sleep
        self._clock = clock or time.monotonic
        self._logger = logger or _logger

    @classmethod
    def from_settings(cls, settings: NotificationSettings) -> NotificationService:
        """Build a fully configured service from :class:`NotificationSettings`."""
        settings.validate()
        return cls(
            build_notifiers(settings),
            rules=settings.routing,
            max_attempts=settings.max_attempts,
            retry_base_delay=settings.retry_base_delay,
            retry_max_delay=settings.retry_max_delay,
            attempt_timeout=settings.attempt_timeout,
            log_capacity=settings.log_capacity,
            dedup_window=settings.dedup_window,
        )

    # ------------------------------------------------------------------ #
    @property
    def channels(self) -> tuple[str, ...]:
        return tuple(self._notifiers)

    @property
    def delivery_log(self) -> tuple[DeliveryResult, ...]:
        return tuple(self._log)

    def recent(self, limit: int = 10) -> tuple[DeliveryResult, ...]:
        """The last *limit* delivery results, oldest first."""
        if limit <= 0:
            return ()
        return tuple(list(self._log)[-limit:])

    def routing(self, event: str, severity: str) -> tuple[str, ...]:
        """Configured channels selected for *event*/*severity*."""
        return tuple(
            name
            for name in resolve_channels(self._rules, event, severity)
            if name in self._notifiers
        )

    # ------------------------------------------------------------------ #
    def subscribe(
        self,
        source: EventSource,
        event_types: Iterable[type[Any]] | None = None,
    ) -> Callable[[], None]:
        """Register :meth:`handle_event` on an EventBus-like *source*.

        Uses the unified ``source.subscribe(handler)`` API (every event) when
        available, and otherwise falls back to registering the handler for
        each concrete event type through ``source.on(...)``. Returns an
        unsubscribe callable.
        """
        if event_types is None:
            subscribe_all = getattr(source, "subscribe", None)
            if callable(subscribe_all):
                return subscribe_all(self.handle_event)
        types = tuple(event_types) if event_types is not None else _default_event_types()
        unsubscribers = [source.on(event_type, self.handle_event) for event_type in types]

        def unsubscribe() -> None:
            for unsub in unsubscribers:
                unsub()

        return unsubscribe

    async def handle_event(self, event: Any) -> list[DeliveryResult]:
        """Async event-bus handler; never raises."""
        try:
            return await self.notify(event)
        except Exception:
            self._logger.exception("notification handler failed for %r", event)
            return []

    async def notify(
        self,
        event: Any,
        *,
        severity: str | None = None,
        channels: Iterable[str] | None = None,
        dedup_key: str | None = None,
    ) -> list[DeliveryResult]:
        """Render *event* and deliver it; rendering failures are isolated."""
        try:
            name = _event_name(event)
            fields_ = _event_fields(event)
            notification = render_notification(
                name,
                fields_,
                templates=self._templates,
                dedup_key=dedup_key,
            )
            if severity is not None:
                notification = replace(notification, severity=severity)
            return await self.send(notification, channels=channels)
        except Exception:
            self._logger.exception("failed to render notification for %r", event)
            return []

    async def send(
        self,
        notification: Notification,
        *,
        channels: Iterable[str] | None = None,
    ) -> list[DeliveryResult]:
        """Deliver one rendered notification, isolating each channel."""
        targets = self._targets(notification, channels)
        if not targets:
            self._logger.debug(
                "no notification channel for event %s (severity %s)",
                notification.event,
                notification.severity,
            )
            return []
        key = self._dedup_key(notification)
        if self._is_duplicate(key):
            deduped = [
                DeliveryResult(
                    channel=name,
                    notification_id=notification.id,
                    ok=True,
                    attempts=0,
                    deduplicated=True,
                )
                for name in targets
            ]
            self._record(deduped)
            return deduped
        self._remember(key)
        results: list[DeliveryResult] = []
        for name in targets:
            results.append(await self._deliver(self._notifiers[name], notification))
        self._record(results)
        return results

    # ------------------------------------------------------------------ #
    def _targets(
        self, notification: Notification, channels: Iterable[str] | None
    ) -> tuple[str, ...]:
        requested = (
            tuple(channels)
            if channels is not None
            else resolve_channels(self._rules, notification.event, notification.severity)
        )
        return tuple(dict.fromkeys(name for name in requested if name in self._notifiers))

    async def _deliver(
        self, notifier: Notifier, notification: Notification
    ) -> DeliveryResult:
        started = self._clock()
        last_error = "delivery failed"
        attempts = 0
        while attempts < self._max_attempts:
            attempts += 1
            try:
                result = await asyncio.wait_for(
                    notifier.send(notification), timeout=self._attempt_timeout
                )
            except TimeoutError:
                last_error = f"timed out after {self._attempt_timeout:g}s"
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
            else:
                if isinstance(result, DeliveryResult) and result.ok:
                    return replace(
                        result,
                        channel=notifier.name,
                        notification_id=notification.id,
                        attempts=attempts,
                        duration=self._clock() - started,
                    )
                last_error = (
                    result.error
                    if isinstance(result, DeliveryResult) and result.error
                    else "delivery failed"
                )
            if attempts < self._max_attempts:
                delay = min(
                    self._retry_base_delay * (2 ** (attempts - 1)),
                    self._retry_max_delay,
                )
                await self._sleep(delay)
        self._logger.warning(
            "notification %s to %s failed after %d attempt(s): %s",
            notification.id,
            notifier.name,
            attempts,
            last_error,
        )
        return DeliveryResult(
            channel=notifier.name,
            notification_id=notification.id,
            ok=False,
            attempts=attempts,
            error=last_error,
            duration=self._clock() - started,
        )

    def _dedup_key(self, notification: Notification) -> str:
        if notification.dedup_key:
            return notification.dedup_key
        payload = {
            "event": notification.event,
            "severity": notification.severity,
            "fields": {
                key: value
                for key, value in notification.fields.items()
                if key != "timestamp"
            },
        }
        encoded = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def _is_duplicate(self, key: str) -> bool:
        if self._dedup_window <= 0:
            return False
        now = self._clock()
        expired = [
            seen_key
            for seen_key, seen_at in self._seen.items()
            if now - seen_at >= self._dedup_window
        ]
        for seen_key in expired:
            del self._seen[seen_key]
        return key in self._seen

    def _remember(self, key: str) -> None:
        if self._dedup_window > 0:
            self._seen[key] = self._clock()

    def _record(self, results: Iterable[DeliveryResult]) -> None:
        self._log.extend(results)


def _default_event_types() -> tuple[type[Any], ...]:
    from taskflow.events.events import Event

    collected: list[type[Any]] = []
    stack: list[type[Any]] = [Event]
    while stack:
        current = stack.pop()
        for subclass in current.__subclasses__():
            collected.append(subclass)
            stack.append(subclass)
    return tuple(collected)


def _event_name(event: Any) -> str:
    if isinstance(event, Notification):
        return event.event or "Notification"
    name = getattr(event, "name", None)
    if isinstance(name, str) and name:
        return name
    return type(event).__name__


def _event_fields(event: Any) -> dict[str, Any]:
    """Structured, secret-free event data used by templates and dedup."""
    if isinstance(event, Notification):
        return dict(event.fields)
    if is_dataclass(event) and not isinstance(event, type):
        return {
            item.name: getattr(event, item.name)
            for item in fields(event)
            if item.name != "timestamp"
        }
    if isinstance(event, Mapping):
        return {str(key): value for key, value in event.items() if key != "timestamp"}
    data = getattr(event, "__dict__", None)
    if isinstance(data, dict):
        return {str(key): value for key, value in data.items() if key != "timestamp"}
    return {}
