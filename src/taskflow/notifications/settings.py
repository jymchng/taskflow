"""Typed notification configuration.

Values come from ``TASKFLOW_NOTIFY_*`` environment variables and/or a
``[notifications]`` section in a TOML/JSON/YAML config file (environment wins).
Secrets (Discord webhook URL, SMTP password, Telegram bot token) are masked in
``repr``, ``to_dict`` and :meth:`NotificationSettings.masked` so they can be
logged or printed safely.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, fields, replace
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

from taskflow.config.settings import load_config_file
from taskflow.exceptions import ConfigurationError

__all__ = [
    "CHANNELS",
    "DEFAULT_ROUTING",
    "NotificationSettings",
    "RoutingRule",
]

CHANNELS: tuple[str, ...] = ("discord", "email", "telegram")

_ENV_PREFIX = "TASKFLOW_NOTIFY_"

_SECRET_FIELDS = frozenset(
    {"discord_webhook_url", "email_password", "telegram_bot_token"}
)

_BOOL_FIELDS = frozenset({"email_use_ssl", "email_starttls"})
_INT_FIELDS = frozenset({"email_smtp_port", "max_attempts", "log_capacity"})
_FLOAT_FIELDS = frozenset(
    {"retry_base_delay", "retry_max_delay", "attempt_timeout", "dedup_window"}
)
_TUPLE_FIELDS = frozenset({"email_to"})

_ENV_FIELDS: tuple[tuple[str, str], ...] = (
    ("discord_webhook_url", "DISCORD_WEBHOOK_URL"),
    ("email_smtp_host", "EMAIL_SMTP_HOST"),
    ("email_smtp_port", "EMAIL_SMTP_PORT"),
    ("email_username", "EMAIL_USERNAME"),
    ("email_password", "EMAIL_PASSWORD"),
    ("email_from", "EMAIL_FROM"),
    ("email_to", "EMAIL_TO"),
    ("email_use_ssl", "EMAIL_USE_SSL"),
    ("email_starttls", "EMAIL_STARTTLS"),
    ("telegram_bot_token", "TELEGRAM_BOT_TOKEN"),
    ("telegram_chat_id", "TELEGRAM_CHAT_ID"),
    ("max_attempts", "MAX_ATTEMPTS"),
    ("retry_base_delay", "RETRY_BASE_DELAY"),
    ("retry_max_delay", "RETRY_MAX_DELAY"),
    ("attempt_timeout", "ATTEMPT_TIMEOUT"),
    ("log_capacity", "LOG_CAPACITY"),
    ("dedup_window", "DEDUP_WINDOW"),
    ("routing", "ROUTES"),
)


@dataclass(frozen=True, slots=True)
class RoutingRule:
    """Map matching events/severities to channels.

    A rule matches when every non-empty selector matches: ``events`` uses
    :mod:`fnmatch` patterns (``Task*``, ``WorkflowFailed``), ``severities``
    matches exact severity names. Empty selectors match everything, so a rule
    with only ``channels`` set is the fallback.
    """

    channels: tuple[str, ...]
    events: tuple[str, ...] = ()
    severities: tuple[str, ...] = ()

    def matches(self, event: str, severity: str) -> bool:
        event_match = not self.events or any(
            fnmatchcase(event, pattern) for pattern in self.events
        )
        severity_match = not self.severities or severity in self.severities
        return event_match and severity_match

    def to_dict(self) -> dict[str, Any]:
        return {
            "channels": list(self.channels),
            "events": list(self.events),
            "severities": list(self.severities),
        }


DEFAULT_ROUTING: tuple[RoutingRule, ...] = (
    RoutingRule(
        ("discord", "email"),
        events=("TaskFailed", "TaskDeadLettered", "WorkflowFailed"),
    ),
    RoutingRule(("discord",), events=("TaskRetried",)),
    RoutingRule(("telegram",), events=("WorkerStopped", "ScheduleMisfired")),
)


@dataclass(frozen=True, slots=True)
class NotificationSettings:
    """All notification settings, validated eagerly."""

    # Discord
    discord_webhook_url: str = ""
    # Email (SMTP)
    email_smtp_host: str = ""
    email_smtp_port: int = 587
    email_username: str = ""
    email_password: str = ""
    email_from: str = ""
    email_to: tuple[str, ...] = ()
    email_use_ssl: bool = False
    email_starttls: bool = True
    # Telegram
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    # Delivery behaviour
    max_attempts: int = 3
    retry_base_delay: float = 0.5
    retry_max_delay: float = 10.0
    attempt_timeout: float = 10.0
    log_capacity: int = 100
    dedup_window: float = 300.0
    routing: tuple[RoutingRule, ...] = DEFAULT_ROUTING

    # ------------------------------------------------------------------ #
    def __repr__(self) -> str:
        parts = []
        for item in fields(self):
            value = getattr(self, item.name)
            if item.name in _SECRET_FIELDS and value:
                value = "***"
            parts.append(f"{item.name}={value!r}")
        return f"NotificationSettings({', '.join(parts)})"

    def masked(self) -> dict[str, Any]:
        """A logging-safe view with secrets replaced by ``***``."""
        data: dict[str, Any] = {}
        for item in fields(self):
            value = getattr(self, item.name)
            if item.name in _SECRET_FIELDS and value:
                value = "***"
            data[item.name] = value
        return data

    def to_dict(self, *, mask_secrets: bool = True) -> dict[str, Any]:
        data = self.masked() if mask_secrets else {f.name: getattr(self, f.name) for f in fields(self)}
        data["routing"] = [rule.to_dict() for rule in self.routing]
        return data

    # ------------------------------------------------------------------ #
    def channels(self) -> tuple[str, ...]:
        """Channel names that are fully configured, in stable order."""
        configured = []
        if self.discord_webhook_url:
            configured.append("discord")
        if self.email_smtp_host and self.email_from and self.email_to:
            configured.append("email")
        if self.telegram_bot_token and self.telegram_chat_id:
            configured.append("telegram")
        return tuple(configured)

    def validate(self) -> NotificationSettings:
        """Raise :class:`ConfigurationError` on the first invalid setting."""
        if not 1 <= self.email_smtp_port <= 65535:
            raise ConfigurationError(
                f"email_smtp_port must be between 1 and 65535 (got {self.email_smtp_port!r})",
                hint="use 587 for STARTTLS, 465 for implicit SSL or 25 for plain SMTP",
                context={"field": "email_smtp_port", "value": self.email_smtp_port},
            )
        if self.max_attempts < 1:
            raise ConfigurationError(
                f"max_attempts must be >= 1 (got {self.max_attempts!r})"
            )
        if self.retry_base_delay < 0:
            raise ConfigurationError(
                f"retry_base_delay must be >= 0 (got {self.retry_base_delay!r})"
            )
        if self.retry_max_delay < self.retry_base_delay:
            raise ConfigurationError(
                "retry_max_delay must be >= retry_base_delay "
                f"(got max={self.retry_max_delay!r}, base={self.retry_base_delay!r})"
            )
        if self.attempt_timeout <= 0:
            raise ConfigurationError(
                f"attempt_timeout must be > 0 (got {self.attempt_timeout!r})"
            )
        if self.log_capacity < 1:
            raise ConfigurationError(
                f"log_capacity must be >= 1 (got {self.log_capacity!r})"
            )
        if self.dedup_window < 0:
            raise ConfigurationError(
                f"dedup_window must be >= 0 (got {self.dedup_window!r})"
            )
        if self.discord_webhook_url and not self.discord_webhook_url.startswith(
            ("https://", "http://")
        ):
            raise ConfigurationError(
                "discord_webhook_url must be an http(s) URL",
                hint="copy the webhook URL from the Discord channel settings",
            )
        if self.email_smtp_host:
            if not self.email_from:
                raise ConfigurationError(
                    "email_from is required when email_smtp_host is set"
                )
            if not self.email_to:
                raise ConfigurationError(
                    "email_to is required when email_smtp_host is set"
                )
        if self.telegram_bot_token and not self.telegram_chat_id:
            raise ConfigurationError(
                "telegram_chat_id is required when telegram_bot_token is set"
            )
        if self.telegram_chat_id and not self.telegram_bot_token:
            raise ConfigurationError(
                "telegram_bot_token is required when telegram_chat_id is set"
            )
        for rule in self.routing:
            if not rule.channels:
                raise ConfigurationError("routing rules need at least one channel")
            unknown = sorted(set(rule.channels) - set(CHANNELS))
            if unknown:
                raise ConfigurationError(
                    f"routing rule references unknown channel(s): {unknown}",
                    hint=f"known channels: {', '.join(CHANNELS)}",
                )
        return self

    def validated(self) -> NotificationSettings:
        """Validated copy (convenience for programmatic construction)."""
        return replace(self).validate()

    # ------------------------------------------------------------------ #
    @classmethod
    def from_mapping(cls, data: Mapping[str, Any]) -> NotificationSettings:
        """Build and validate from a mapping (file section or env values)."""
        known = {item.name for item in fields(cls)}
        aliases = {"routes": "routing"}
        unknown = sorted(set(data) - known - set(aliases))
        if unknown:
            raise ConfigurationError(
                f"unknown notification settings: {unknown}",
                hint="see docs/notifications.md for the supported TASKFLOW_NOTIFY_* names",
            )
        kwargs: dict[str, Any] = {}
        for raw_key, raw_value in data.items():
            key = aliases.get(raw_key, raw_key)
            if raw_value is None:
                continue
            kwargs[key] = _coerce(key, raw_value)
        settings = cls(**kwargs)
        return settings.validate()

    @classmethod
    def from_env(
        cls, environ: Mapping[str, str] | None = None
    ) -> NotificationSettings:
        """Read ``TASKFLOW_NOTIFY_*`` variables (validated)."""
        env = os.environ if environ is None else environ
        data: dict[str, Any] = {}
        for field_name, suffix in _ENV_FIELDS:
            raw = env.get(_ENV_PREFIX + suffix)
            if raw is None or raw == "":
                continue
            data[field_name] = raw
        return cls.from_mapping(data)

    @classmethod
    def load(
        cls,
        config_path: str | os.PathLike[str] | None = None,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> NotificationSettings:
        """Load a config file section, then let environment variables win."""
        data: dict[str, Any] = {}
        if config_path is not None:
            raw = load_config_file(Path(config_path))
            section = raw.get("notifications", raw.get("notification"))
            if section is None:
                known = {item.name for item in fields(cls)} | {"routes"}
                section = raw if known & set(raw) else {}
            if not isinstance(section, Mapping):
                raise ConfigurationError(
                    "the notifications config section must be a mapping"
                )
            data.update(section)
        env = os.environ if environ is None else environ
        for field_name, suffix in _ENV_FIELDS:
            value = env.get(_ENV_PREFIX + suffix)
            if value is not None and value != "":
                data[field_name] = value
        return cls.from_mapping(data)


def _coerce(key: str, value: Any) -> Any:
    if key in _BOOL_FIELDS:
        return _as_bool(key, value)
    if key in _INT_FIELDS:
        return _as_int(key, value)
    if key in _FLOAT_FIELDS:
        return _as_float(key, value)
    if key in _TUPLE_FIELDS:
        return _as_tuple(value)
    if key == "routing":
        return _as_routing(value)
    return str(value).strip()


def _as_bool(key: str, value: Any) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    raise ConfigurationError(
        f"{key} must be a boolean (got {value!r})",
        hint="use true/false, yes/no, on/off or 1/0",
    )


def _as_int(key: str, value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        raise ConfigurationError(f"{key} must be an integer (got {value!r})") from None


def _as_float(key: str, value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ConfigurationError(f"{key} must be a number (got {value!r})") from None


def _as_tuple(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        return tuple(item.strip() for item in value.split(",") if item.strip())
    if isinstance(value, Iterable) and not isinstance(value, (bytes, Mapping)):
        return tuple(str(item).strip() for item in value if str(item).strip())
    raise ConfigurationError(
        f"expected a comma-separated string or a list (got {value!r})"
    )


def _as_routing(value: Any) -> tuple[RoutingRule, ...]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            raise ConfigurationError(
                f"routing must be JSON (got {value!r})",
                hint='example: [{"events": ["TaskFailed"], "channels": ["discord"]}]',
            ) from None
    if isinstance(value, Mapping):
        rules = []
        for key, channels in value.items():
            selector = {"events": [key]} if key not in ("debug", "info", "warning", "error", "critical") else {"severities": [key]}
            selector["channels"] = channels
            rules.append(_as_rule(selector))
        return tuple(rules)
    if isinstance(value, Iterable) and not isinstance(value, (str, bytes)):
        return tuple(_as_rule(item) for item in value)
    raise ConfigurationError(f"routing must be a list or mapping (got {value!r})")


def _as_rule(value: Any) -> RoutingRule:
    if isinstance(value, RoutingRule):
        return value
    if not isinstance(value, Mapping):
        raise ConfigurationError(
            f"each routing rule must be a mapping (got {value!r})"
        )
    unknown = sorted(set(value) - {"channels", "events", "severities"})
    if unknown:
        raise ConfigurationError(f"unknown routing rule keys: {unknown}")
    if "channels" not in value:
        raise ConfigurationError("routing rules require a 'channels' key")
    return RoutingRule(
        channels=_as_tuple(value["channels"]),
        events=_as_tuple(value.get("events", ())),
        severities=_as_tuple(value.get("severities", ())),
    )
