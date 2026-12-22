"""Notification delivery protocols and value objects.

A :class:`Notifier` is a channel adapter (Discord, email, Telegram, ...): it
takes a rendered :class:`Notification` and delivers it, returning a
:class:`DeliveryResult` or raising :class:`NotificationError`. Retries,
timeouts, routing and deduplication live in
:class:`taskflow.notifications.service.NotificationService`, not in the
adapters, so a channel stays small and easy to fake in tests.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from taskflow._utils import new_id, utcnow
from taskflow.exceptions import TaskflowError

__all__ = [
    "DeliveryResult",
    "Notification",
    "NotificationError",
    "Notifier",
]

#: Severities understood by the default routing rules and templates.
SEVERITIES = ("debug", "info", "warning", "error", "critical")


class NotificationError(TaskflowError):
    """A channel could not deliver a notification."""


@dataclass(frozen=True, slots=True)
class Notification:
    """A rendered, channel-independent notification.

    ``fields`` carries the structured event data used for the delivery log
    and for deduplication; it should never contain secrets.
    """

    title: str
    body: str
    event: str = ""
    severity: str = "info"
    fields: Mapping[str, Any] = field(default_factory=dict)
    dedup_key: str | None = None
    timestamp: datetime = field(default_factory=utcnow)
    id: str = field(default_factory=lambda: new_id("ntf"))

    def __post_init__(self) -> None:
        if not isinstance(self.title, str) or not self.title.strip():
            raise ValueError("notification title must be a non-empty string")
        if not isinstance(self.body, str):
            raise TypeError("notification body must be a string")
        if not isinstance(self.severity, str) or not self.severity.strip():
            raise ValueError("notification severity must be a non-empty string")


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """Outcome of one channel delivery (after retries)."""

    channel: str
    notification_id: str
    ok: bool
    attempts: int = 1
    error: str | None = None
    duration: float = 0.0
    deduplicated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "notification_id": self.notification_id,
            "ok": self.ok,
            "attempts": self.attempts,
            "error": self.error,
            "duration": round(self.duration, 6),
            "deduplicated": self.deduplicated,
        }


@runtime_checkable
class Notifier(Protocol):
    """Async channel adapter.

    Implementations expose a stable ``name`` (used in routing rules) and a
    ``send`` coroutine. ``send`` may raise; the service retries and isolates
    the failure.
    """

    name: str

    async def send(self, message: Notification) -> DeliveryResult: ...
