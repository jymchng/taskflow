"""Serializer protocol shared by all formats."""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

__all__ = ["Serializer"]


@runtime_checkable
class Serializer(Protocol):
    """Transform Python values to bytes and back.

    Implementations must be deterministic and must never execute code
    contained in the payload (no pickle, no eval). ``name`` is the identifier
    stored alongside payloads so formats can evolve independently.
    """

    @property
    def name(self) -> str: ...

    def serialize(self, value: Any) -> bytes: ...

    def deserialize(self, payload: bytes) -> Any: ...
