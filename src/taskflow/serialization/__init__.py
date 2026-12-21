"""Pluggable serialization for task arguments and results.

The default serializer is JSON with explicit type-tagging for datetimes,
UUIDs, Decimals, enums, bytes, sets/tuples and (optionally) pydantic models.
Pickle is deliberately not provided as an unrestricted default because
deserializing untrusted pickle payloads can execute arbitrary code.
"""

from taskflow.serialization.json_serializer import JSONSerializer
from taskflow.serialization.protocols import Serializer
from taskflow.serialization.registry import SerializerRegistry
from taskflow.serialization.security import SignedSerializer, SizeLimitedSerializer

__all__ = [
    "JSONSerializer",
    "Serializer",
    "SerializerRegistry",
    "SignedSerializer",
    "SizeLimitedSerializer",
]
