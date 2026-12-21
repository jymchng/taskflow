"""Serialization security wrappers: payload size limits and HMAC signing."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any

from taskflow.exceptions import DeserializationError, SerializationError
from taskflow.serialization.protocols import Serializer

__all__ = ["SignedSerializer", "SizeLimitedSerializer"]

_MAGIC = b"TFS1"


class SizeLimitedSerializer:
    """Reject payloads above ``max_bytes`` (protects backends and the loop)."""

    def __init__(self, inner: Serializer, *, max_bytes: int = 1_000_000) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self._inner = inner
        self._max_bytes = max_bytes

    @property
    def name(self) -> str:
        return self._inner.name

    def serialize(self, value: Any) -> bytes:
        payload = self._inner.serialize(value)
        if len(payload) > self._max_bytes:
            raise SerializationError(
                f"serialized payload is {len(payload)} bytes, exceeding the configured limit of {self._max_bytes}"
            )
        return payload

    def deserialize(self, payload: bytes) -> Any:
        if len(payload) > self._max_bytes:
            raise DeserializationError(
                f"payload is {len(payload)} bytes, exceeding the configured limit of {self._max_bytes}"
            )
        return self._inner.deserialize(payload)


class SignedSerializer:
    """HMAC-SHA256 payload signing (integrity, not secrecy).

    Format: ``TFS1:<hex signature>:<inner payload>``. Signing keys must be
    distributed out-of-band to every producer and consumer.
    """

    def __init__(self, inner: Serializer, *, key: bytes | str) -> None:
        self._inner = inner
        self._key = key.encode() if isinstance(key, str) else key

    @property
    def name(self) -> str:
        return self._inner.name

    def _sign(self, payload: bytes) -> str:
        return hmac.new(self._key, payload, hashlib.sha256).hexdigest()

    def serialize(self, value: Any) -> bytes:
        inner_payload = self._inner.serialize(value)
        signature = self._sign(inner_payload)
        return _MAGIC + b":" + signature.encode("ascii") + b":" + inner_payload

    def deserialize(self, payload: bytes) -> Any:
        if not payload.startswith(_MAGIC + b":"):
            raise DeserializationError("payload is not signed with the expected format")
        try:
            _, signature, inner_payload = payload.split(b":", 2)
        except ValueError:
            raise DeserializationError("malformed signed payload") from None
        expected = self._sign(inner_payload).encode("ascii")
        if not hmac.compare_digest(signature, expected):
            raise DeserializationError("payload signature verification failed")
        return self._inner.deserialize(inner_payload)
