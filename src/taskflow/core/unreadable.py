"""Stand-in for a stored argument that this process cannot reconstruct."""

from __future__ import annotations

import json
from typing import Any

__all__ = ["UnreadableValue", "find_unreadable"]


class UnreadableValue:
    """Takes the place of one argument whose stored form cannot be decoded.

    Typically its class cannot be imported here. The stored form is kept in
    ``raw`` and written back unchanged when the record is saved again, so a
    process that does know the class can still read it. ``str()`` names the
    reason but never shows the stored data.
    """

    __slots__ = ("raw", "reason")

    def __init__(self, raw: dict[str, Any], reason: str) -> None:
        self.raw = raw
        self.reason = reason

    def __repr__(self) -> str:
        return f"<unreadable: {self.reason}>"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, UnreadableValue) and self.raw == other.raw

    def __hash__(self) -> int:
        return hash(json.dumps(self.raw, sort_keys=True))


def find_unreadable(args: Any, kwargs: Any) -> str | None:
    """Why ``args``/``kwargs`` cannot be used, or ``None`` when they can."""
    stack = [(args, 0), (kwargs, 0)]
    while stack:
        value, depth = stack.pop()
        kind = type(value)
        if kind is UnreadableValue:
            return str(value.reason)
        if depth > 32:  # deeper than the serializer goes
            continue
        if kind is dict:
            value = value.values()
        elif kind not in (list, tuple, set, frozenset):
            continue
        stack.extend((item, depth + 1) for item in value)
    return None
