"""Regression tests pinning the JSON serializer fast-path semantics.

The encoder/decoder now return plain containers untouched when nothing inside
them needs a type tag, and skip recursion into primitive values.  These tests
pin the exact wire format and every behaviour that must survive that
optimization: tagged round-trips, subclasses, depth limits, key validation and
error handling.
"""

from __future__ import annotations

import json
from collections import OrderedDict
from datetime import UTC, date, datetime, time
from decimal import Decimal
from enum import Enum
from uuid import UUID

import pytest

from taskflow.exceptions import DeserializationError, SerializationError
from taskflow.serialization import JSONSerializer


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class StrSubclass(str):
    pass


class IntSubclass(int):
    pass


class ListSubclass(list):
    pass


class DictSubclass(dict):
    pass


@pytest.fixture
def serializer() -> JSONSerializer:
    return JSONSerializer(allow_all=True)


def test_plain_tree_wire_format_is_unchanged(serializer):
    value = {"a": [1, 2, 3], "b": {"c": True, "d": None}, "e": 1.5}
    encoded = serializer.serialize(value)
    assert encoded == json.dumps(
        value, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    assert serializer.deserialize(encoded) == value


def test_plain_containers_roundtrip_without_copies(serializer):
    value = {"args": [1, "two", None, True], "kwargs": {"x": 1.5}}
    raw = json.loads(serializer.serialize(value))
    decoded = serializer.deserialize(serializer.serialize(value))
    assert decoded == raw == value


def test_tagged_values_nested_in_plain_containers_roundtrip(serializer):
    when = datetime(2026, 3, 1, 8, 30, tzinfo=UTC)
    value = {
        "outer": [1, {"inner": [b"bytes", when, (1, 2)]}],
        "empty": {},
        "empty_list": [],
    }
    decoded = serializer.deserialize(serializer.serialize(value))
    assert decoded["outer"][0] == 1
    assert decoded["outer"][1]["inner"] == [b"bytes", when, (1, 2)]
    assert decoded["empty"] == {} and decoded["empty_list"] == []


def test_all_supported_tagged_types_roundtrip(serializer):
    value = {
        "dt": datetime(2026, 3, 1, 8, 30, tzinfo=UTC),
        "d": date(2026, 3, 1),
        "t": time(9, 0),
        "dec": Decimal("12.345"),
        "u": UUID("12345678-1234-5678-1234-567812345678"),
        "enum": Color.RED,
        "tuple": (1, 2),
        "set": {1, 2},
        "frozen": frozenset({"a"}),
        "bytes": b"\x00\xff",
        "bytearray": bytearray(b"ab"),
        "nan": float("nan"),
        "inf": float("inf"),
        "ninf": float("-inf"),
    }
    decoded = serializer.deserialize(serializer.serialize(value))
    for key in ("dt", "d", "t", "dec", "u"):
        assert decoded[key] == value[key]
    assert decoded["enum"] is Color.RED
    assert decoded["tuple"] == (1, 2)
    assert decoded["set"] == {1, 2}
    assert decoded["frozen"] == frozenset({"a"})
    assert decoded["bytes"] == b"\x00\xff"
    assert decoded["bytearray"] == bytearray(b"ab")
    assert decoded["nan"] != decoded["nan"]  # NaN is never equal to itself
    assert decoded["inf"] == float("inf") and decoded["ninf"] == float("-inf")


def test_subclasses_still_encode_correctly(serializer):
    value = {
        "str": StrSubclass("s"),
        "int": IntSubclass(7),
        "list": ListSubclass([1, 2]),
        "dict": DictSubclass({"a": 1}),
        "ordered": OrderedDict([("b", 2), ("a", 1)]),
    }
    decoded = serializer.deserialize(serializer.serialize(value))
    assert decoded == {"str": "s", "int": 7, "list": [1, 2], "dict": {"a": 1}, "ordered": {"b": 2, "a": 1}}


def test_bool_is_not_encoded_as_int(serializer):
    assert serializer.serialize(True) == b"true"
    assert serializer.serialize([True, False]) == b"[true,false]"


def test_non_string_dict_key_still_rejected(serializer):
    with pytest.raises(SerializationError, match="dict keys must be strings"):
        serializer.serialize({1: "x"})
    # An invalid key after a plain prefix is still caught.
    with pytest.raises(SerializationError, match="dict keys must be strings"):
        serializer.serialize({"ok": 1, 2: "x"})


def test_max_depth_enforced_for_plain_containers():
    shallow = JSONSerializer(max_depth=2)
    with pytest.raises(SerializationError, match="maximum nesting depth"):
        shallow.serialize([[[[1]]]])
    # Exactly at the limit is fine.
    assert shallow.serialize([[1]]) == b"[[1]]"
    with pytest.raises(DeserializationError, match="maximum nesting depth"):
        shallow.deserialize(b"[[[[1]]]]")
    assert shallow.deserialize(b"[[1]]") == [[1]]


def test_max_depth_enforced_for_tagged_values():
    shallow = JSONSerializer(max_depth=2, allow_all=True)
    deep = b"x"
    for _ in range(3):  # bytes at depth 3, past the limit
        deep = (deep,)
    with pytest.raises(SerializationError, match="maximum nesting depth"):
        shallow.serialize(deep)
    assert shallow.deserialize(shallow.serialize(((b"x",),))) == ((b"x",),)


def test_unknown_tag_and_corrupt_payloads_rejected(serializer):
    with pytest.raises(DeserializationError):
        serializer.deserialize(b'{"__tf": "nope"}')
    with pytest.raises(DeserializationError):
        serializer.deserialize(b"not json")
    with pytest.raises(DeserializationError):
        serializer.deserialize(b'{"__tf": "datetime", "v": "not-a-date"}')


def test_deserialize_accepts_bytearray_and_str_payloads(serializer):
    payload = serializer.serialize({"a": [1, 2]})
    assert serializer.deserialize(bytearray(payload)) == {"a": [1, 2]}
    assert serializer.deserialize(payload.decode("utf-8")) == {"a": [1, 2]}


def test_non_bytes_payload_rejected(serializer):
    with pytest.raises(DeserializationError, match="expected bytes payload"):
        serializer.deserialize(123)  # type: ignore[arg-type]


def test_unsupported_type_still_raises(serializer):
    with pytest.raises(SerializationError, match="not JSON-serializable"):
        serializer.serialize(object())


def test_tag_key_with_non_string_value_is_treated_as_plain_dict(serializer):
    # ``{"__tf": None}`` is a normal dict: the tag lookup only triggers on a
    # non-None value.
    payload = serializer.serialize({"__tf": None, "v": 1})
    assert serializer.deserialize(payload) == {"__tf": None, "v": 1}
