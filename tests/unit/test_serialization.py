"""Serialization round-trip and security tests."""

import dataclasses
import json
from collections import OrderedDict
from datetime import UTC, date, datetime, time, timezone
from decimal import Decimal
from enum import Enum
from uuid import UUID

import pytest

from taskflow.exceptions import DeserializationError, SerializationError
from taskflow.secrets import SecretRef
from taskflow.serialization import (
    JSONSerializer,
    SerializerRegistry,
    SignedSerializer,
    SizeLimitedSerializer,
)


class Color(Enum):
    RED = "red"
    BLUE = "blue"


@dataclasses.dataclass
class Point:
    x: int
    y: str


class Model:
    """Duck-typed pydantic-like model at module scope (importable path)."""

    __module__ = "unit.test_serialization"

    def __init__(self, name: str, score: float):
        self.name = name
        self.score = score

    def model_dump(self, mode: str = "python") -> dict:
        return {"name": self.name, "score": self.score}

    @classmethod
    def model_validate(cls, data: dict) -> "Model":
        return cls(name=data["name"], score=data["score"])

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Model) and (self.name, self.score) == (other.name, other.score)


def test_primitives_roundtrip():
    s = JSONSerializer(allow_all=True)
    value = {"a": 1, "b": [1.5, "x", None, True]}
    assert s.deserialize(s.serialize(value)) == value


def test_typed_values_roundtrip():
    s = JSONSerializer(allowed_imports=["tests.unit.*", "unit.*"])
    dt = datetime(2026, 3, 1, 8, 30, tzinfo=UTC)
    value = {
        "dt": dt,
        "d": date(2026, 3, 1),
        "t": time(9, 0),
        "dec": Decimal("12.345"),
        "u": UUID("12345678-1234-5678-1234-567812345678"),
        "e": Color.RED,
        "tuple": (1, 2, 3),
        "set": {1, 2, 3},
        "frozen": frozenset({"a"}),
        "bytes": b"\x00binary\xff",
        "dataclass": Point(x=3, y="hi"),
        "secret": SecretRef("env:TOKEN"),
    }
    decoded = s.deserialize(s.serialize(value))
    assert decoded["dt"] == dt
    assert decoded["d"] == value["d"]
    assert decoded["t"] == value["t"]
    assert decoded["dec"] == value["dec"]
    assert decoded["u"] == value["u"]
    assert decoded["e"] is Color.RED
    assert decoded["tuple"] == (1, 2, 3)
    assert decoded["set"] == {1, 2, 3}
    assert decoded["frozen"] == frozenset({"a"})
    assert decoded["bytes"] == b"\x00binary\xff"
    assert decoded["dataclass"] == Point(x=3, y="hi")
    assert decoded["secret"] == SecretRef("env:TOKEN")


def test_pydantic_models_roundtrip_when_allowed():
    pytest.importorskip("pydantic")  # ensure optional stack exists; duck-typed model below
    s = JSONSerializer(allowed_imports=["tests.unit.*", "unit.*"])
    model = Model(name="task", score=9.5)
    decoded = s.deserialize(s.serialize({"m": model}))
    assert decoded["m"] == model


def test_class_reconstruction_denied_by_default():
    s = JSONSerializer()  # no allowlist
    payload = s.serialize({"e": Color.RED})
    with pytest.raises(DeserializationError, match="allowed_imports"):
        s.deserialize(payload)


def test_allow_all_trusts_every_module():
    s = JSONSerializer(allow_all=True)
    decoded = s.deserialize(s.serialize(Color.BLUE))
    assert decoded is Color.BLUE


def test_corrupt_payload_raises_deserialization_error():
    s = JSONSerializer()
    with pytest.raises(DeserializationError):
        s.deserialize(b"this is not json")
    with pytest.raises(DeserializationError):
        s.deserialize(b'{"__tf": "unknown-tag"}')
    with pytest.raises(DeserializationError):
        s.deserialize(b'{"__tf": "datetime", "v": "not-a-date"}')


def test_unserializable_type_raises():
    s = JSONSerializer()

    class Opaque: ...

    with pytest.raises(SerializationError):
        s.serialize({"obj": Opaque()})


def test_non_string_dict_keys_rejected():
    s = JSONSerializer()
    with pytest.raises(SerializationError):
        s.serialize({1: "int key"})


def test_size_limited_serializer():
    inner = JSONSerializer()
    limited = SizeLimitedSerializer(inner, max_bytes=64)
    with pytest.raises(SerializationError, match="exceeding"):
        limited.serialize({"blob": "x" * 500})
    with pytest.raises(DeserializationError, match="exceeding"):
        limited.deserialize(b"x" * 500)


def test_signed_serializer_roundtrip_and_tamper_detection():
    inner = JSONSerializer()
    signed = SignedSerializer(inner, key="shared-secret")
    value = {"hello": "world"}
    payload = signed.serialize(value)
    assert signed.deserialize(payload) == value
    # tampering invalidates the signature
    corrupted = payload[:-1] + b'X'
    with pytest.raises(DeserializationError, match="signature"):
        signed.deserialize(corrupted)
    # unsigned payloads rejected
    with pytest.raises(DeserializationError):
        signed.deserialize(inner.serialize(value))


def test_serializer_registry():
    registry = SerializerRegistry()
    assert registry.get("json") is registry.default
    assert "json" in registry.names()
    from taskflow.exceptions import ConfigurationError

    with pytest.raises(ConfigurationError):
        registry.get("msgpack")


def test_timezone_aware_datetimes_preserved():
    s = JSONSerializer()
    sg = timezone(timedelta_hours(8))
    value = datetime(2026, 3, 1, 9, 0, tzinfo=sg)
    decoded = s.deserialize(s.serialize(value))
    assert decoded == value


def timedelta_hours(hours: int):
    from datetime import timedelta

    return timedelta(hours=hours)


def test_unreadable_arguments_are_kept_and_written_back() -> None:
    from tests.fixtures.typed_args import WHEN, Item, Point

    from taskflow.core.unreadable import UnreadableValue, find_unreadable

    serializer = JSONSerializer(allow_all=True)
    missing = {"__tf": "enum", "cls": "gone.module.Color", "v": "s3cret"}
    stored = {
        "nested": [{"__tf": "tuple", "v": [1, missing]}, {"__tf": "set", "v": [missing]}],
        # A class is never built around a stand-in: the whole value is unreadable.
        "outer": json.loads(serializer.serialize(Point(1, WHEN))),
        "invalid": json.loads(serializer.serialize(Item(name="a", day=WHEN.date()))),
        "unknown": {"__tf": "from-a-newer-version", "v": 1},
        "fine": {"__tf": "bytes", "v": "eA=="},
    }
    stored["outer"]["v"]["when"] = missing
    stored["invalid"]["v"]["day"] = "s3cret"
    value = serializer.deserialize_arguments(json.dumps(stored), dict)

    assert value["fine"] == b"x"
    assert value["nested"][0][0] == 1
    assert value["nested"][1] == {value["nested"][0][1]}
    for name in ("outer", "invalid", "unknown"):
        assert isinstance(value[name], UnreadableValue)
        assert "s3cret" not in repr(value[name])
    assert find_unreadable((), {"a": value["nested"]}) == (
        "cannot import 'gone.module.Color' for enum argument: No module named 'gone'"
    )
    assert json.loads(serializer.serialize(value)) == stored


@pytest.mark.parametrize("container", [list, dict])
@pytest.mark.parametrize("payload", ["{broken", "3", ""])
def test_corrupt_stored_arguments_stay_unreadable(container: type, payload: str) -> None:
    from taskflow.core.unreadable import find_unreadable

    serializer = JSONSerializer()
    value = serializer.deserialize_arguments(payload, container)
    assert isinstance(value, container)
    assert find_unreadable(value, {}) is not None
    again = serializer.deserialize_arguments(serializer.serialize(value).decode(), container)
    assert again == value


# -- type tags from untrusted data ------------------------------------------
CALLS: list[object] = []


def record_call(*args: object, **kwargs: object) -> str:
    CALLS.append((args, kwargs))
    return "called"


@pytest.mark.parametrize(
    "value",
    [
        {"__tf": "enum", "cls": f"{__name__}.record_call", "v": "x"},
        {"__tf": "tuple", "v": [1]},
        {"__tf": "unknown", "v": 1},
        {"__tf": 1},
        {"__tf": {"__tf": "tuple", "v": []}, "at": datetime(2026, 1, 1, tzinfo=UTC)},
        OrderedDict({"__tf": "secret", "v": "env:HOME"}),
    ],
)
def test_a_dict_that_looks_like_a_type_tag_stays_a_dict(value: dict[str, object]) -> None:
    serializer = JSONSerializer(allow_all=True)
    CALLS.clear()
    for wrapped in (value, [value], {"a": value}, (value,)):
        stored = serializer.serialize(wrapped)
        assert serializer.deserialize(stored) == wrapped
    kwargs = serializer.serialize({"a": value}).decode()
    assert serializer.deserialize_arguments(kwargs, dict) == {"a": value}
    assert CALLS == []


@pytest.mark.parametrize(
    ("tag", "content"),
    [("enum", "x"), ("dataclass", {"x": 1}), ("pydantic", {"x": 1})],
)
def test_a_class_tag_only_builds_a_class_of_its_kind(tag: str, content: object) -> None:
    serializer = JSONSerializer(allow_all=True)
    CALLS.clear()
    for path in (f"{__name__}.record_call", "decimal.Decimal"):
        payload = json.dumps({"__tf": tag, "cls": path, "v": content}).encode()
        with pytest.raises(DeserializationError, match=f"is not a class the {tag} tag"):
            serializer.deserialize(payload)
    assert CALLS == []


@pytest.mark.parametrize("opening", ["[", '{"a":'])
def test_nesting_beyond_the_json_parser_is_a_deserialization_error(opening: str) -> None:
    with pytest.raises(DeserializationError):
        JSONSerializer().deserialize(opening.encode() * 100_000)
