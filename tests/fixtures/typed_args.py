"""Task arguments of every type the tagged JSON serializer supports."""

from __future__ import annotations

import dataclasses
import enum
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from taskflow.secrets import SecretRef


class Color(enum.Enum):
    RED = "red"


@dataclasses.dataclass
class Point:
    x: int
    when: datetime


class Item(BaseModel):
    name: str
    day: date


WHEN = datetime(2026, 1, 2, 3, 4, 5, 678, tzinfo=UTC)

TYPED_VALUES: dict[str, Any] = {
    "plain": {"s": "text", "i": 1, "f": 1.5, "b": True, "n": None, "l": [1, [2]]},
    "datetime": WHEN,
    "naive_datetime": datetime(2026, 1, 2, 3, 4, 5),
    "date": date(2026, 1, 2),
    "time": time(3, 4, 5),
    "tuple": (1, ("a", 2)),
    "empty_tuple": (),
    "set": {1, 2, 3},
    "frozenset": frozenset({"a", "b"}),
    "bytes": b"\x00\xffraw",
    "bytearray": bytearray(b"mutable"),
    "decimal": Decimal("1.10"),
    "uuid": UUID("12345678-1234-5678-1234-567812345678"),
    "nan": float("nan"),
    "inf": float("inf"),
    "minus_inf": float("-inf"),
    "secret": SecretRef("env:API_KEY"),
    "enum": Color.RED,
    "dataclass": Point(1, WHEN),
    "pydantic": Item(name="a", day=date(2026, 1, 2)),
    "nested": {"rows": [(WHEN, {"price": Decimal("2.50"), "tags": {b"x", b"y"}})], "text": "h\u00e9"},
}


def describe(value: Any) -> Any:
    """``value`` as comparable data that keeps every type, NaN and secret names."""
    kind = type(value).__name__
    if isinstance(value, dict):
        return kind, {key: describe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return kind, [describe(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return kind, sorted(repr(describe(item)) for item in value)
    if isinstance(value, SecretRef):
        return kind, value.reference
    return kind, repr(value)
