"""Secret references and redaction helpers.

Task arguments must not carry plaintext secrets by default. Pass a
:class:`SecretRef` instead — it persists only a *reference* (environment
variable name, vault path, ...) and renders redacted in logs, errors and
admin APIs. Actual resolution is the application's responsibility
(explicit, documented, no magic resolution in taskflow itself).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import Any

__all__ = ["REDACTED", "SECRET_KEY_PATTERN", "SecretRef", "redact_mapping"]

REDACTED = "***"

_SECRET_KEY_WORDS = ("password", "passwd", "secret", "token", "api_key", "apikey", "authorization", "credential")


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(word in lowered for word in _SECRET_KEY_WORDS)


@dataclasses.dataclass(frozen=True, slots=True)
class SecretRef:
    """A pointer to a secret, safe to persist and log.

    Example::

        @task()
        async def send_report(api_key: SecretRef, ...): ...

        await scheduler.enqueue(send_report, api_key=SecretRef("env:REPORT_API_KEY"))
    """

    reference: str

    def __str__(self) -> str:
        return REDACTED

    def __repr__(self) -> str:
        return "SecretRef(***)"

    def resolve(self) -> str:
        """Resolve ``env:NAME`` references from the process environment.

        Other schemes raise ``NotImplementedError`` — applications using vault
        paths should resolve them in task code via ``self.reference``.
        """
        import os

        if self.reference.startswith("env:"):
            name = self.reference[4:]
            value = os.environ.get(name)
            if value is None:
                raise KeyError(f"environment variable {name!r} is not set")
            return value
        raise NotImplementedError(
            f"cannot resolve secret reference {self.reference!r}; resolve it in application code"
        )


def redact_mapping(
    values: Mapping[str, Any], *, sensitive_keys: frozenset[str] | set[str] | None = None, _depth: int = 0
) -> dict[str, Any]:
    """Return a copy of *values* safe for logging.

    ``SecretRef`` instances, values under sensitive-looking keys and values
    under explicitly declared ``sensitive_keys`` are replaced with ``***``.
    Nested mappings are redacted one level deep.
    """
    declared = {k.lower() for k in (sensitive_keys or ())}
    redacted: dict[str, Any] = {}
    for key, value in values.items():
        key_str = str(key)
        if isinstance(value, SecretRef):
            redacted[key_str] = REDACTED
        elif isinstance(value, Mapping) and _depth < 1:
            redacted[key_str] = redact_mapping(value, sensitive_keys=sensitive_keys, _depth=_depth + 1)
        elif key_str.lower() in declared or (_is_sensitive_key(key_str) and isinstance(value, str)):
            redacted[key_str] = REDACTED
        else:
            redacted[key_str] = value
    return redacted


SECRET_KEY_PATTERN = _SECRET_KEY_WORDS
