"""Secret references and redaction helpers.

Task arguments must not carry plaintext secrets by default. Pass a
:class:`SecretRef` instead — it persists only a *reference* (environment
variable name, vault path, ...) and renders redacted in logs, errors and
admin APIs. Actual resolution is the application's responsibility
(explicit, documented, no magic resolution in taskflow itself).
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from taskflow.core.task import TaskDefinition

__all__ = ["REDACTED", "SECRET_KEY_PATTERN", "SecretRef", "redact_arguments", "redact_mapping", "redact_url"]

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
    under explicitly declared ``sensitive_keys`` are replaced with ``***``,
    whatever their type. ``None`` and booleans under a key that only looks
    sensitive stay visible.
    Nested mappings are redacted one level deep.
    """
    declared = {k.lower() for k in (sensitive_keys or ())}
    redacted: dict[str, Any] = {}
    for key, value in values.items():
        key_str = str(key)
        if isinstance(value, SecretRef) or key_str.lower() in declared or (
            _is_sensitive_key(key_str) and value is not None and not isinstance(value, bool)
        ):
            redacted[key_str] = REDACTED
        elif isinstance(value, Mapping) and _depth < 1:
            redacted[key_str] = redact_mapping(value, sensitive_keys=sensitive_keys, _depth=_depth + 1)
        else:
            redacted[key_str] = value
    return redacted


def redact_arguments(
    definition: TaskDefinition | None, args: Sequence[Any], kwargs: Mapping[str, Any]
) -> tuple[list[Any], dict[str, Any]]:
    """A task's arguments, safe for showing.

    Positional arguments follow the rules of :func:`redact_mapping` under the
    name of their parameter. Those without a known parameter are hidden. So is
    every value when *definition* is ``None``: which arguments the task declares
    in ``sensitive_args`` is then unknown.
    """
    from taskflow.core.unreadable import UnreadableValue

    def hide(value: Any) -> Any:
        # Keeps the reason, which never quotes the data, but not the data.
        return UnreadableValue({}, value.reason) if isinstance(value, UnreadableValue) else REDACTED

    if definition is None:
        return [hide(value) for value in args], {str(k): hide(v) for k, v in kwargs.items()}
    sensitive = set(definition.sensitive_args)

    def show(name: str | None, value: Any) -> Any:
        if name is None:
            return hide(value)
        shown = redact_mapping({name: value}, sensitive_keys=sensitive)[name]
        return hide(value) if shown is REDACTED else shown

    names = definition.positional_names(len(args))
    return (
        [show(name, value) for name, value in zip(names, args, strict=True)],
        {str(key): show(str(key), value) for key, value in kwargs.items()},
    )


_URL_PASSWORD = re.compile(r"(\w*password=)[^&#]*", re.IGNORECASE)
_DSN_PASSWORD = re.compile(
    r"(\w*password\s*=\s*)('(?:\\.|[^'\\])*'?|(?:\\.|\S)*)", re.IGNORECASE | re.DOTALL
)


def redact_url(url: str) -> str:
    """A database URL or ``key=value`` DSN with its passwords as ``***``.

    Everything between the user name and the last ``@`` counts as the password,
    so one with unescaped special characters is hidden as a whole too.
    """
    scheme, separator, rest = url.partition("://")
    if not separator or not re.fullmatch(r"[\w+.-]+", scheme):
        return _DSN_PASSWORD.sub(rf"\g<1>{REDACTED}", url)
    userinfo, at, address = rest.rpartition("@")
    user, colon, _ = userinfo.partition(":")
    if colon:
        userinfo = f"{user}:{REDACTED}"
    return _URL_PASSWORD.sub(rf"\g<1>{REDACTED}", f"{scheme}://{userinfo}{at}{address}")


SECRET_KEY_PATTERN = _SECRET_KEY_WORDS
