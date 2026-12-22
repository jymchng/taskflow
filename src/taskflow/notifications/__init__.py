"""Notification delivery for taskflow events.

Channel adapters (Discord, email, Telegram) implement the async ``Notifier``
protocol; :class:`NotificationService` subscribes to the in-process event bus,
renders a template, routes by event/severity and delivers with retries,
timeouts, deduplication and an in-memory delivery log.

Zero runtime dependencies: every channel uses the standard library.
"""

from taskflow.notifications.discord import DiscordNotifier
from taskflow.notifications.email import EmailNotifier
from taskflow.notifications.protocols import (
    DeliveryResult,
    Notification,
    NotificationError,
    Notifier,
)
from taskflow.notifications.service import (
    EventSource,
    NotificationService,
    build_notifiers,
    resolve_channels,
)
from taskflow.notifications.settings import (
    CHANNELS,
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
    "CHANNELS",
    "DEFAULT_ROUTING",
    "DEFAULT_TEMPLATES",
    "DeliveryResult",
    "DiscordNotifier",
    "EmailNotifier",
    "EventSource",
    "Notification",
    "NotificationError",
    "NotificationService",
    "NotificationSettings",
    "NotificationTemplate",
    "Notifier",
    "RoutingRule",
    "TelegramNotifier",
    "build_notifiers",
    "render_notification",
    "resolve_channels",
]
