"""Default JSON serializer with explicit, versioned type tags.

Design rules (see docs/architecture/serialization.md):

* Plain JSON types pass through unchanged.
* Non-JSON-native values are tagged ``{"__tf": "<tag>", ...}`` so decoding is
  unambiguous and round-trips are lossless for supported types.
* A dict of the caller's that has a ``__tf`` key itself is stored under the
  ``dict`` tag, so data from outside is never decoded as a type tag.
* Class reconstruction (enums, dataclasses, pydantic models) requires the
  defining module to be allow-listed; this prevents arbitrary imports from
  untrusted payloads. A tag only builds a class of its own kind and never calls
  anything else its path names.
* Unknown tags, oversized nesting and malformed payloads raise
  ``DeserializationError`` instead of failing silently.
"""

from __future__ import annotations

import base64
import binascii
import dataclasses
import fnmatch
import importlib
import json
import math
from collections.abc import Sequence
from datetime import date, datetime
from datetime import time as dt_time
from decimal import Decimal, DecimalException
from enum import Enum
from typing import Any
from uuid import UUID

from taskflow.core.unreadable import UnreadableValue
from taskflow.exceptions import DeserializationError, SerializationError
from taskflow.secrets import SecretRef

__all__ = ["JSONSerializer"]

_TAG = "__tf"

# Types that survive JSON round-trips unchanged; used to skip recursion.
_PLAIN_TYPES = frozenset((str, int, bool, float, type(None)))


class JSONSerializer:
    """Interoperable default serializer.

    Args:
        allowed_imports: Glob patterns for modules whose classes may be
            reconstructed during deserialization (e.g. ``["myapp.models.*"]``).
            ``None`` denies all cross-module reconstruction.
        allow_all: Trust every module (for trusted single-tenant deployments
            only). Overrides ``allowed_imports``.
        max_depth: Maximum nesting depth of encoded structures.
    """

    def __init__(
        self,
        *,
        allowed_imports: Sequence[str] | None = None,
        allow_all: bool = False,
        max_depth: int = 32,
    ) -> None:
        self._allowed = tuple(allowed_imports) if allowed_imports is not None else ()
        self._allow_all = allow_all
        self._max_depth = max_depth

    @property
    def name(self) -> str:
        return "json"

    # ------------------------------------------------------------------ #
    def serialize(self, value: Any) -> bytes:
        encoded = _encode(value, depth=0, max_depth=self._max_depth)
        try:
            text = json.dumps(encoded, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise SerializationError(f"value is not JSON-serializable: {exc}") from exc
        return text.encode("utf-8")

    # ------------------------------------------------------------------ #
    def _resolve_class(self, path: str, tag: str) -> type:
        """Import a class referenced by a payload tag, enforcing the allow-list."""
        if not path or len(path) > 300:
            raise DeserializationError(f"invalid class path in {tag} tag")
        if not self._allow_all:
            module = path.rsplit(".", 1)[0]
            if not any(
                fnmatch.fnmatch(module, pattern) or fnmatch.fnmatch(path, pattern)
                for pattern in self._allowed
            ):
                raise DeserializationError(
                    f"reconstructing {tag} class {path!r} is not allowed; "
                    "add its module to JSONSerializer(allowed_imports=...)"
                )
        try:
            module_path, _, attr_chain = path.rpartition(".")
            obj: Any = importlib.import_module(module_path)
            for attr in attr_chain.split("."):
                obj = getattr(obj, attr)
        except (ImportError, AttributeError, ValueError) as exc:
            raise DeserializationError(f"cannot import {path!r} for {tag} tag: {exc}") from exc
        if not isinstance(obj, type) or not _is_kind(obj, tag):
            raise DeserializationError(f"{path!r} is not a class the {tag} tag can build")
        return obj

    def deserialize(self, payload: bytes) -> Any:
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        if not isinstance(payload, (bytes, bytearray)):
            raise DeserializationError(f"expected bytes payload, got {type(payload).__name__}")
        try:
            raw = json.loads(payload)
        except (ValueError, RecursionError) as exc:  # ValueError covers bad UTF-8
            raise DeserializationError(f"invalid JSON payload: {exc}") from exc
        return _decode(raw, self)

    def deserialize_arguments(self, payload: str, container: type) -> Any:
        """Decode stored task arguments, keeping what cannot be read.

        For persistence backends: one argument whose class cannot be imported
        must not make a record, or a list containing it, unreadable. Each such
        value becomes an ``UnreadableValue``, which :meth:`serialize` writes
        back as it was stored. ``container`` is ``list`` or ``dict``.
        """
        try:
            value = _decode(json.loads(payload), self, lenient=True)
            if isinstance(value, container):
                return value
            reason = f"stored arguments are not a {container.__name__}"
        except (ValueError, RecursionError, DeserializationError) as exc:
            reason = f"stored arguments are corrupt: {exc}"
        # Tagged with a name no version decodes, so it stays unreadable.
        broken = UnreadableValue({_TAG: "unreadable", "v": payload}, reason)
        return [broken] if container is list else {"<unreadable>": broken}


# ---------------------------------------------------------------------- #
# Encoding
# ---------------------------------------------------------------------- #
def _encode(value: Any, *, depth: int, max_depth: int) -> Any:
    if depth > max_depth:
        raise SerializationError(f"structure exceeds maximum nesting depth ({max_depth})")
    # Exact-type fast paths: the overwhelmingly common case is a tree of
    # plain JSON containers and primitives, which we can return untouched
    # instead of rebuilding every dict/list.
    kind = type(value)
    if kind is str or kind is int or kind is bool or value is None:
        return value
    if kind is dict:
        encoded_dict: dict[Any, Any] | None = None
        for key, item in value.items():
            if type(key) is not str and not isinstance(key, str):
                raise SerializationError(
                    f"dict keys must be strings for JSON serialization, got {type(key).__name__}"
                )
            if encoded_dict is None:
                if depth < max_depth and not _needs_encode(item):
                    continue
                encoded_dict = dict(value)
            encoded_dict[key] = _encode(item, depth=depth + 1, max_depth=max_depth)
        return _untagged(value if encoded_dict is None else encoded_dict)
    if kind is list:
        encoded_list: list[Any] | None = None
        for index, item in enumerate(value):
            if encoded_list is None:
                if depth < max_depth and not _needs_encode(item):
                    continue
                encoded_list = list(value)
            encoded_list[index] = _encode(item, depth=depth + 1, max_depth=max_depth)
        return value if encoded_list is None else encoded_list
    if kind is float:
        if math.isnan(value):
            return {_TAG: "float", "v": "nan"}
        if math.isinf(value):
            return {_TAG: "float", "v": "inf" if value > 0 else "-inf"}
        return value
    # Slow path: subclasses and tagged types keep the original isinstance
    # dispatch so behaviour is unchanged for them.
    if isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return {_TAG: "float", "v": "nan"}
        if math.isinf(value):
            return {_TAG: "float", "v": "inf" if value > 0 else "-inf"}
        return value
    if isinstance(value, (list,)):
        return [_encode(item, depth=depth + 1, max_depth=max_depth) for item in value]
    if isinstance(value, dict):
        encoded: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise SerializationError(
                    f"dict keys must be strings for JSON serialization, got {type(key).__name__}"
                )
            encoded[key] = _encode(item, depth=depth + 1, max_depth=max_depth)
        return _untagged(encoded)
    if isinstance(value, tuple):
        return {_TAG: "tuple", "v": [_encode(i, depth=depth + 1, max_depth=max_depth) for i in value]}
    if isinstance(value, (set, frozenset)):
        tag = "frozenset" if isinstance(value, frozenset) else "set"
        return {_TAG: tag, "v": [_encode(i, depth=depth + 1, max_depth=max_depth) for i in value]}
    if isinstance(value, bytes):
        return {_TAG: "bytes", "v": base64.b64encode(value).decode("ascii")}
    if isinstance(value, bytearray):
        return {_TAG: "bytearray", "v": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, datetime):
        return {_TAG: "datetime", "v": value.isoformat()}
    if isinstance(value, date):
        return {_TAG: "date", "v": value.isoformat()}
    if isinstance(value, dt_time):
        return {_TAG: "time", "v": value.isoformat()}
    if isinstance(value, Decimal):
        return {_TAG: "decimal", "v": str(value)}
    if isinstance(value, UUID):
        return {_TAG: "uuid", "v": str(value)}
    if isinstance(value, UnreadableValue):
        return value.raw
    if isinstance(value, SecretRef):
        return {_TAG: "secret", "v": value.reference}
    if isinstance(value, Enum):
        return {
            _TAG: "enum",
            "cls": _class_path(type(value)),
            "v": _encode(value.value, depth=depth + 1, max_depth=max_depth),
        }
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        fields = {f.name: _encode(getattr(value, f.name), depth=depth + 1, max_depth=max_depth) for f in dataclasses.fields(value)}
        return {_TAG: "dataclass", "cls": _class_path(type(value)), "v": fields}
    if _looks_like_pydantic(value):
        return {
            _TAG: "pydantic",
            "cls": _class_path(type(value)),
            "v": value.model_dump(mode="json"),
        }
    raise SerializationError(
        f"type {type(value).__module__}.{type(value).__qualname__} is not JSON-serializable; "
        "register a custom Serializer for it"
    )


def _untagged(encoded: dict[Any, Any]) -> dict[Any, Any]:
    """Mark a caller's dict that would otherwise be decoded as a type tag."""
    if encoded.get(_TAG) is None:
        return encoded
    return {_TAG: "dict", "v": encoded}


def _needs_encode(value: Any) -> bool:
    """Whether ``value`` could be transformed by :func:`_encode`.

    Primitives that pass through unchanged return ``False`` so containers of
    them can be returned as-is.
    """
    kind = type(value)
    if kind is str or kind is int or kind is bool or value is None:
        return False
    if kind is float:
        return not math.isfinite(value)  # nan/inf get a type tag
    return True


def _looks_like_pydantic(value: Any) -> bool:
    cls = type(value)
    return hasattr(value, "model_dump") and hasattr(cls, "model_validate") and dataclasses.is_dataclass(cls) is False


def _is_kind(cls: type, tag: str) -> bool:
    """Whether :func:`_encode` writes instances of *cls* under *tag*."""
    if tag == "enum":
        return issubclass(cls, Enum)
    if tag == "dataclass":
        return dataclasses.is_dataclass(cls)
    return hasattr(cls, "model_validate") and hasattr(cls, "model_dump")


def _class_path(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


# ---------------------------------------------------------------------- #
# Decoding
# ---------------------------------------------------------------------- #
def _decode(value: Any, serializer: JSONSerializer, *, depth: int = 0, lenient: bool = False) -> Any:
    max_depth = serializer._max_depth
    if depth > max_depth:
        raise DeserializationError(f"payload exceeds maximum nesting depth ({max_depth})")
    kind = type(value)
    if kind is list:
        if depth < max_depth:
            for item in value:
                if type(item) not in _PLAIN_TYPES:
                    break
            else:
                return value  # nothing to decode, nothing to copy
        return [_decode(item, serializer, depth=depth + 1, lenient=lenient) for item in value]
    if kind is dict:
        tag = value.get(_TAG)
        if tag is None:
            if depth < max_depth:
                for item in value.values():
                    if type(item) not in _PLAIN_TYPES:
                        break
                else:
                    return value
            return {key: _decode(item, serializer, depth=depth + 1, lenient=lenient) for key, item in value.items()}
        return _decode_tagged(str(tag), value, serializer, depth=depth + 1, lenient=lenient)
    if isinstance(value, list):
        return [_decode(item, serializer, depth=depth + 1, lenient=lenient) for item in value]
    if isinstance(value, dict):
        tag = value.get(_TAG)
        if tag is None:
            return {key: _decode(item, serializer, depth=depth + 1, lenient=lenient) for key, item in value.items()}
        return _decode_tagged(str(tag), value, serializer, depth=depth + 1, lenient=lenient)
    return value


def _decode_tagged(
    tag: str, value: dict[str, Any], serializer: JSONSerializer, *, depth: int, lenient: bool = False
) -> Any:
    if lenient:
        # Containers keep their readable items; anything else is all or nothing,
        # so a class is never built around a stand-in.
        inner = tag in ("tuple", "dict", "set", "frozenset")
        try:
            return _decode_tagged_value(tag, value, serializer, depth=depth, lenient=inner)
        except Exception as exc:  # importing or building a class can raise anything
            return UnreadableValue(value, _unreadable_reason(tag, value, exc))
    return _decode_tagged_value(tag, value, serializer, depth=depth, lenient=False)


def _unreadable_reason(tag: str, value: dict[str, Any], exc: Exception) -> str:
    """Describe a decoding failure without quoting the stored data."""
    cause = exc.__cause__ or exc
    if "cls" not in value:
        return f"invalid or unknown type tag {tag!r}"
    if isinstance(cause, (ImportError, AttributeError)):
        return f"cannot import {value['cls']!r} for {tag} argument: {cause}"
    return f"cannot rebuild {tag} argument of class {value['cls']!r} ({type(cause).__name__})"


def _decode_tagged_value(
    tag: str, value: dict[str, Any], serializer: JSONSerializer, *, depth: int, lenient: bool
) -> Any:
    if tag == "tuple":
        return tuple(_decode(item, serializer, depth=depth, lenient=lenient) for item in value["v"])
    if tag == "dict":
        return {
            key: _decode(item, serializer, depth=depth, lenient=lenient)
            for key, item in value["v"].items()
        }
    if tag == "set":
        return {_decode(item, serializer, depth=depth, lenient=lenient) for item in value["v"]}
    if tag == "frozenset":
        return frozenset(_decode(item, serializer, depth=depth, lenient=lenient) for item in value["v"])
    if tag == "bytes":
        try:
            return base64.b64decode(value["v"], validate=True)
        except (binascii.Error, ValueError) as exc:
            raise DeserializationError(f"invalid base64 in bytes tag: {exc}") from exc
    if tag == "bytearray":
        try:
            return bytearray(base64.b64decode(value["v"], validate=True))
        except (binascii.Error, ValueError) as exc:
            raise DeserializationError(f"invalid base64 in bytearray tag: {exc}") from exc
    if tag == "float":
        text = value["v"]
        try:
            return {"nan": math.nan, "inf": math.inf, "-inf": -math.inf}[text]
        except KeyError:
            raise DeserializationError(f"invalid float tag value {text!r}") from None
    if tag == "datetime":
        try:
            return datetime.fromisoformat(str(value["v"]))
        except ValueError as exc:
            raise DeserializationError(f"invalid datetime tag: {exc}") from exc
    if tag == "date":
        try:
            return date.fromisoformat(str(value["v"]))
        except ValueError as exc:
            raise DeserializationError(f"invalid date tag: {exc}") from exc
    if tag == "time":
        try:
            return dt_time.fromisoformat(str(value["v"]))
        except ValueError as exc:
            raise DeserializationError(f"invalid time tag: {exc}") from exc
    if tag == "decimal":
        try:
            return Decimal(str(value["v"]))
        except DecimalException as exc:
            raise DeserializationError(f"invalid decimal tag: {exc}") from exc
    if tag == "uuid":
        try:
            return UUID(str(value["v"]))
        except (ValueError, AttributeError, TypeError) as exc:
            raise DeserializationError(f"invalid uuid tag: {exc}") from exc
    if tag == "secret":
        return SecretRef(str(value["v"]))
    if tag == "enum":
        cls = serializer._resolve_class(str(value.get("cls", "")), tag)
        raw = _decode(value.get("v"), serializer, depth=depth)
        try:
            return cls(raw)
        except ValueError as exc:
            raise DeserializationError(f"value {raw!r} is not a member of {cls.__name__}") from exc
    if tag == "dataclass":
        cls = serializer._resolve_class(str(value.get("cls", "")), tag)
        fields = value.get("v", {})
        if not isinstance(fields, dict):
            raise DeserializationError("dataclass tag payload must be an object")
        decoded = {key: _decode(item, serializer, depth=depth) for key, item in fields.items()}
        try:
            return cls(**decoded)
        except TypeError as exc:
            raise DeserializationError(f"cannot reconstruct {cls.__name__}: {exc}") from exc
    if tag == "pydantic":
        cls = serializer._resolve_class(str(value.get("cls", "")), tag)
        raw = value.get("v")
        if not isinstance(raw, dict):
            raise DeserializationError("pydantic tag payload must be an object")
        try:
            return cls.model_validate(raw)  # type: ignore[attr-defined]
        except Exception as exc:  # pydantic raises its own ValidationError hierarchy
            raise DeserializationError(f"cannot validate pydantic model {cls.__name__}: {exc}") from exc
    raise DeserializationError(f"unknown type tag {tag!r}; the payload may be corrupt or from a newer version")
