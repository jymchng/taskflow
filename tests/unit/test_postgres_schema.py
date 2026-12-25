"""The PostgreSQL schema statements, without a server."""

from __future__ import annotations

from taskflow.backends.postgres import _CREATES, _DDL


def test_every_schema_statement_names_what_it_creates() -> None:
    """A statement that cannot be recognized would never be sent."""
    statements = [part for part in _DDL.split(";") if part.strip()]
    assert len(statements) > 30
    assert [s for s in statements if len(_CREATES.findall(s)) != 1] == []
