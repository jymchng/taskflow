"""Storing workflow documents as JSON without losing value types.

A document mixes the runtime's own bookkeeping with user values: inputs, step
arguments, map items and event payloads. Plain JSON turns their datetimes into
strings and their tuples into lists.

The stored document stays plain JSON, exactly as earlier versions wrote it, so
older instances keep reading and writing it. Values that plain JSON cannot
represent get a second, typed copy in the top-level ``"typed"`` list, as
``[path, digest of the plain value, tagged JSON text]``. Older instances carry the
list along unchanged. If one of them changed a value, the digest no longer
matches and the plain value wins.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
from typing import Any

from taskflow.exceptions import TaskflowError
from taskflow.serialization import JSONSerializer

__all__ = ["dump_workflow_document", "load_workflow_document"]

logger = logging.getLogger("taskflow.persistence")

_TYPED = "typed"
# Whole floats from here on print without ".0" ("1e+16"), and PostgreSQL's jsonb
# returns them as integers. Text is safe from that.
_JSONB_FLOAT_LIMIT = 1e16
_SERIALIZER = JSONSerializer(allow_all=True)


def dump_workflow_document(document: dict[str, Any]) -> str:
    """The JSON text to store for *document*."""
    typed: list[list[Any]] = []
    plain = _plain({k: v for k, v in document.items() if k != _TYPED}, [], typed)
    for path, digest, value in document.get(_TYPED) or ():
        # Copies this process could not decode; see load_workflow_document.
        if _digest(_lookup(plain, path)) == digest:
            typed.append([path, digest, value])
    if typed:
        plain[_TYPED] = typed
    return json.dumps(plain, default=str)


def load_workflow_document(stored: str | bytes | dict[str, Any]) -> dict[str, Any]:
    """The document behind *stored*: its JSON text, or that text already parsed.

    A value whose class cannot be imported here (an enum of another
    application, say) or no longer accepts it stays plain. Its typed copy is
    kept in the document, so that saving the document again does not lose it
    for the others.
    """
    document: dict[str, Any] = dict(stored) if isinstance(stored, dict) else json.loads(stored)
    unreadable = []
    for entry in document.pop(_TYPED, None) or ():
        path, digest, tagged = entry
        if _digest(_lookup(document, path)) != digest:
            continue  # changed by an older instance
        try:
            value = _SERIALIZER.deserialize(tagged.encode("utf-8"))
        except Exception as exc:  # importing or building a class can raise anything
            # Only import errors are quoted: others may contain the stored value.
            cause = exc.__cause__ or exc
            reason = exc if isinstance(cause, ImportError | AttributeError) else type(cause).__name__
            logger.warning("workflow %s: %s stays plain: %s", document.get("id"), path, reason)
            unreadable.append(entry)
            continue
        _lookup(document, path[:-1])[path[-1]] = value
    if unreadable:
        document[_TYPED] = unreadable
    return document


def _plain(value: Any, path: list[str | int], typed: list[list[Any]]) -> Any:
    """The plain JSON form of *value*; lossy parts are added to *typed*."""
    kind = type(value)
    if kind is str or kind is int or kind is bool or value is None:
        return value
    if kind is float and abs(value) < _JSONB_FLOAT_LIMIT:
        return value
    if kind is dict and all(type(key) is str for key in value):
        return {key: _plain(item, [*path, key], typed) for key, item in value.items()}
    if kind is list:
        return [_plain(item, [*path, index], typed) for index, item in enumerate(value)]
    plain: Any
    if isinstance(value, dict | list | tuple | str | int):
        try:
            plain = json.loads(json.dumps(value, default=str, allow_nan=False))
        except ValueError:  # nan and inf are not JSON; PostgreSQL rejects them
            plain = str(value)
    elif isinstance(value, float) and math.isfinite(value):
        plain = float(value)
    else:
        plain = str(value)  # what default=str makes of it
    try:
        tagged = _SERIALIZER.serialize(value).decode("utf-8")
    except TaskflowError:
        return plain  # no typed form exists, for example an arbitrary object
    # Skip values plain JSON does represent, such as an OrderedDict of strings.
    if not isinstance(value, dict | list | str | int) or json.loads(tagged) != plain:
        typed.append([path, _digest(plain), tagged])
    return plain


_MISSING = object()


def _lookup(value: Any, path: list[str | int]) -> Any:
    for part in path:
        try:
            value = value[part]
        except (KeyError, IndexError, TypeError):
            return _MISSING
    return value


def _digest(value: Any) -> str | None:
    if value is _MISSING:
        return None
    if type(value) is str:  # by far the most common, and safe from what follows
        return hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()[:32]
    # PostgreSQL's jsonb drops the key order and the ".0" of whole numbers.
    text = json.dumps(value, sort_keys=True)
    text = json.dumps(json.loads(text, parse_float=_number), sort_keys=True)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _number(text: str) -> float | int:
    number = float(text)
    return int(number) if number.is_integer() else number
