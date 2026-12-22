"""Shared helpers for contract tests that can run against live services.

The live backends are opt-in through environment variables so the default
suite stays hermetic (memory, SQLite and fakeredis):

* ``TASKFLOW_TEST_POSTGRES_URL`` - a PostgreSQL DSN, e.g.
  ``postgresql://taskflow:taskflow@localhost:5432/taskflow_contract``;
* ``TASKFLOW_TEST_REDIS_URL`` - a Redis URL, e.g.
  ``redis://localhost:6379/0``.

Both URLs must point at disposable test instances: the helpers truncate the
``tf_*`` tables and remove the keys they create.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

POSTGRES_URL_ENV = "TASKFLOW_TEST_POSTGRES_URL"
REDIS_URL_ENV = "TASKFLOW_TEST_REDIS_URL"


def postgres_url() -> str | None:
    """The PostgreSQL DSN for contract tests, or ``None`` when not configured."""
    return os.environ.get(POSTGRES_URL_ENV) or None


def redis_url() -> str | None:
    """The Redis URL for contract tests, or ``None`` when not configured."""
    return os.environ.get(REDIS_URL_ENV) or None


def require_postgres() -> str:
    """Return the PostgreSQL DSN or skip the test when it is not configured."""
    url = postgres_url()
    if url is None:
        pytest.skip(f"set {POSTGRES_URL_ENV} to run PostgreSQL contract tests")
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    return url


def require_redis() -> str:
    """Return the Redis URL or skip the test when it is not configured."""
    url = redis_url()
    if url is None:
        pytest.skip(f"set {REDIS_URL_ENV} to run live Redis contract tests")
    pytest.importorskip("redis")
    return url


def fake_redis_client() -> Any:
    """A fresh in-process Redis client (needs ``fakeredis[lua]`` for scripts)."""
    fakeredis = pytest.importorskip("fakeredis")
    server = fakeredis.FakeServer()
    return fakeredis.FakeAsyncRedis(server=server, decode_responses=True)


@asynccontextmanager
async def live_redis_client() -> AsyncIterator[tuple[Any, str]]:
    """A namespaced client for one contract test against a live Redis.

    Keys live under a unique prefix and are deleted at teardown, so tests never
    collide with each other or leave state behind in the server.
    """
    url = require_redis()
    import redis.asyncio as aioredis

    client = aioredis.from_url(url, decode_responses=True)
    prefix = f"tf-contract-{uuid.uuid4().hex}"
    try:
        await client.ping()
        yield client, prefix
    finally:
        keys = [key async for key in client.scan_iter(match=f"{prefix}:*")]
        if keys:
            await client.delete(*keys)
        try:
            await client.aclose()
        except AttributeError:  # pragma: no cover - redis<5
            await client.close()


async def reset_postgres(dsn: str) -> None:
    """Clear the taskflow tables so every contract test starts from scratch.

    Only tables created by the backend (``tf_*``) are truncated; the DSN is
    expected to point at a disposable test database.
    """
    psycopg = pytest.importorskip("psycopg")
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        cursor = await conn.execute(
            "SELECT tablename FROM pg_tables "
            "WHERE schemaname = current_schema() AND tablename LIKE 'tf\\_%'"
        )
        tables = [row[0] for row in await cursor.fetchall()]
        if tables:
            quoted = ", ".join(f'"{name}"' for name in tables)
            await conn.execute(f"TRUNCATE TABLE {quoted} RESTART IDENTITY CASCADE")
