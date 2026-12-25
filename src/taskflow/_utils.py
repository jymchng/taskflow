"""Internal utilities shared across taskflow modules.

These helpers are private API and not part of the public surface.
"""

from __future__ import annotations

import re
import secrets
import uuid
from datetime import UTC, datetime, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

TASK_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_.<>-]{1,200}$")
QUEUE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_.-]{1,100}$")

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def utcnow() -> datetime:
    """Current time as a timezone-aware UTC datetime."""
    return datetime.now(UTC)


def new_id(prefix: str) -> str:
    """Generate a prefixed unique id (uuid4 based)."""
    return f"{prefix}_{uuid.uuid4().hex}"


def new_token() -> str:
    """Cryptographically random token used for lease ownership."""
    return secrets.token_hex(16)


def to_utc(value: datetime) -> datetime:
    """Normalize a datetime to aware UTC.

    Naive datetimes are interpreted as UTC (never as local time) so behaviour
    is deterministic regardless of host timezone.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def epoch(value: datetime) -> float:
    """Seconds since the Unix epoch for an aware datetime."""
    return value.timestamp()


def from_epoch(seconds: float) -> datetime:
    """Build an aware UTC datetime from epoch seconds."""
    return datetime.fromtimestamp(seconds, tz=UTC)


def ensure_timezone(name: str) -> tzinfo:
    """Resolve an IANA timezone name, raising ``ValueError`` when unknown."""
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        # OSError: the name is a zoneinfo directory ("Europe") or too long.
        raise ValueError(f"unknown timezone: {name!r}") from exc


def validate_task_name(name: str) -> str:
    if not TASK_NAME_PATTERN.match(name):
        raise ValueError(f"invalid task name {name!r}: must match {TASK_NAME_PATTERN.pattern}")
    return name


def validate_queue_name(name: str) -> str:
    if not QUEUE_NAME_PATTERN.fullmatch(name):  # `$` alone allows a final newline
        raise ValueError(f"invalid queue name {name!r}: must match {QUEUE_NAME_PATTERN.pattern}")
    return name


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def format_duration(seconds: float) -> str:
    """Human-friendly duration used in logs and CLI output."""
    if seconds < 1:
        return f"{seconds * 1000:.0f}ms"
    if seconds < 60:
        return f"{seconds:.2f}s"
    minutes, sec = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h{minutes:02d}m{sec:02d}s"
    return f"{minutes}m{sec:02d}s"
