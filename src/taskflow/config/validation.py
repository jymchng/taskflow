"""Configuration validation helpers.

Two layers live here:

* single-value rules (``positive``, ``one_of``, ...) raise the first
  :class:`~taskflow.exceptions.ConfigurationError` immediately - the original
  API, unchanged;
* :class:`ValidationCollector` runs the same rules but records *every*
  failure and raises one :class:`~taskflow.exceptions.ValidationErrors` with
  path-addressed, actionable messages.

Example::

    with ValidationCollector(config) as issues:
        issues.positive("tick_interval", config.tick_interval)
        issues.valid_queue("default_queue", config.default_queue)
        issues.one_of("policy", config.policy, ("skip", "fire_once"))
    # raises ValidationErrors listing all three problems at once
"""

from __future__ import annotations

import re
from typing import Any

from taskflow._utils import ensure_timezone
from taskflow.exceptions import (
    ConfigurationError,
    ValidationErrors,
    ValidationIssue,
)

__all__ = [
    "ValidationCollector",
    "non_negative",
    "one_of",
    "positive",
    "valid_queue",
    "valid_timezone",
]

_QUEUE_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,100}$")

_NO_VALUE = object()


def positive(config: Any, field: str, value: float) -> float:
    if value <= 0:
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field} must be > 0 (got {value!r})",
            hint=f"set {field} to a positive number (for example 1)",
            context={"field": field, "value": value},
        )
    return value


def non_negative(config: Any, field: str, value: float) -> float:
    if value < 0:
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field} must be >= 0 (got {value!r})",
            hint=f"set {field} to zero or a positive number",
            context={"field": field, "value": value},
        )
    return value


def valid_timezone(config: Any, field: str, value: str) -> str:
    try:
        ensure_timezone(value)
    except ValueError as exc:
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field}: {exc}",
            hint="use an IANA timezone name such as 'UTC' or 'Europe/Paris'",
            context={"field": field, "value": value},
        ) from exc
    return value


def one_of(config: Any, field: str, value: str, allowed: tuple[str, ...]) -> str:
    if value not in allowed:
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field} must be one of {allowed} (got {value!r})",
            hint=f"choose one of: {', '.join(allowed)}",
            context={"field": field, "value": value, "allowed": list(allowed)},
        )
    return value


def valid_queue(config: Any, field: str, value: str) -> str:
    if not _QUEUE_NAME.fullmatch(value or ""):  # `$` alone allows a final newline
        raise ConfigurationError(
            f"{config.__class__.__name__}.{field} is not a valid queue name: {value!r}",
            hint="queue names may contain letters, digits, '_', '-' and '.' (1-100 chars)",
            context={"field": field, "value": value},
        )
    return value


class ValidationCollector:
    """Run validation rules and collect every failure instead of stopping at one.

    Pass the configuration object being checked; issue paths are rendered as
    ``<ConfigClass>.<field>``. Use it as a context manager (raises
    :class:`ValidationErrors` on clean exit when anything was recorded) or
    call :meth:`raise_if_any` explicitly::

        issues = ValidationCollector(config)
        issues.positive("tick_interval", config.tick_interval)
        issues.raise_if_any()
    """

    def __init__(self, config: Any) -> None:
        self.config = config
        self.issues: list[ValidationIssue] = []

    # -- recording ------------------------------------------------------ #
    def add(
        self,
        field: str,
        message: str,
        *,
        hint: str | None = None,
        value: Any = _NO_VALUE,
    ) -> None:
        """Record one issue for ``field`` without raising."""
        extra = {} if value is _NO_VALUE else {"value": value}
        self.issues.append(
            ValidationIssue(path=self._path(field), message=message, hint=hint, **extra)
        )

    def _path(self, field: str) -> str:
        return f"{self.config.__class__.__name__}.{field}"

    def _record(self, rule: Any, field: str, *args: Any, value: Any = _NO_VALUE) -> Any:
        try:
            return rule(self.config, field, *args)
        except ConfigurationError as exc:
            context = getattr(exc, "context", {}) or {}
            rejected = value if value is not _NO_VALUE else context.get("value", _NO_VALUE)
            extra = {} if rejected is _NO_VALUE else {"value": rejected}
            self.issues.append(
                ValidationIssue(
                    path=self._path(field),
                    message=getattr(exc, "message", None) or str(exc),
                    hint=getattr(exc, "hint", None),
                    **extra,
                )
            )
            return None

    # -- rule helpers mirroring the single-value API -------------------- #
    def positive(self, field: str, value: float) -> float | None:
        return self._record(positive, field, value, value=value)

    def non_negative(self, field: str, value: float) -> float | None:
        return self._record(non_negative, field, value, value=value)

    def valid_timezone(self, field: str, value: str) -> str | None:
        return self._record(valid_timezone, field, value, value=value)

    def one_of(self, field: str, value: str, allowed: tuple[str, ...]) -> str | None:
        return self._record(one_of, field, value, allowed, value=value)

    def valid_queue(self, field: str, value: str) -> str | None:
        return self._record(valid_queue, field, value, value=value)

    # -- outcome -------------------------------------------------------- #
    def raise_if_any(self) -> None:
        """Raise :class:`ValidationErrors` when at least one issue was recorded."""
        if self.issues:
            raise ValidationErrors(
                self.issues,
                config=self.config.__class__.__name__,
            )

    def __enter__(self) -> ValidationCollector:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is None:
            self.raise_if_any()

    def __len__(self) -> int:
        return len(self.issues)

    def __bool__(self) -> bool:
        return bool(self.issues)
