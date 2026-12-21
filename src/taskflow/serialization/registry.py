"""Registry of serializer implementations."""

from __future__ import annotations

from taskflow.exceptions import ConfigurationError
from taskflow.serialization.json_serializer import JSONSerializer
from taskflow.serialization.protocols import Serializer

__all__ = ["SerializerRegistry"]


class SerializerRegistry:
    """Maps format names to serializer instances.

    ``json`` is always registered as the default. Additional formats (msgpack,
    cbor, ...) can be added by third parties; messages record the format used
    so payloads remain decodable regardless of the current default.
    """

    def __init__(self, *, json_allowed_imports: list[str] | None = None, json_allow_all: bool = False) -> None:
        self._serializers: dict[str, Serializer] = {}
        self._default: Serializer = JSONSerializer(
            allowed_imports=json_allowed_imports, allow_all=json_allow_all
        )
        self.register(self._default, replace=True)

    def register(self, serializer: Serializer, *, replace: bool = False) -> None:
        if not replace and serializer.name in self._serializers:
            raise ConfigurationError(f"serializer {serializer.name!r} is already registered")
        self._serializers[serializer.name] = serializer

    def set_default(self, name: str) -> None:
        self._default = self.get(name)

    def get(self, name: str | None = None) -> Serializer:
        if name is None:
            return self._default
        serializer = self._serializers.get(name)
        if serializer is None:
            raise ConfigurationError(
                f"serializer {name!r} is not registered (available: {sorted(self._serializers)})"
            )
        return serializer

    @property
    def default(self) -> Serializer:
        return self._default

    def names(self) -> list[str]:
        return sorted(self._serializers)
