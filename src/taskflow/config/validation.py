"""Configuration validation helpers."""

from __future__ import annotations

import re
from typing import Any

from taskflow._utils import ensure_timezone
from taskflow.exceptions import ConfigurationError

__all__ = ["non_negative", "one_of", "positive", "valid_queue", "valid_timezone"]

_QUEUE_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,100}$")


def positive(config: Any, field: str, value: float) -> float:
    if value <= 0:
        raise ConfigurationError(f"{config.__class__.__name__}.{field} must be > 0 (got {value!r})")
    return value


def non_negative(config: Any, field: str, value: float) -> float:
    if value < 0:
        raise ConfigurationError(f"{config.__class__.__name__}.{field} must be >= 0 (got {value!r})")
    return value


def valid_timezone(config: Any, field: str, value: str) -> str:
    try:
        ensure_timezone(value)
    except ValueError as exc:
        raise ConfigurationError(f"{config.__class__.__name__}.{field}: {exc}") from exc
    return value


def one_of(config: Any, field: str, value: str, allowed: tuple[str, ...]) -> str:
    if value not in allowed:
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field} must be one of {allowed} (got {value!r})"
        )
    return value


def valid_queue(config: Any, field: str, value: str) -> str:
    if not _QUEUE_NAME.match(value or ""):
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field} is not a valid queue name: {value!r}"
        )
    return value
