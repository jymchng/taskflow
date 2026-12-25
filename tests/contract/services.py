"""Shared helpers for tests that can run against live services.

The live backends are opt-in through environment variables so the default
suite stays hermetic (memory, SQLite and fakeredis):

* ``TASKFLOW_TEST_POSTGRES_URL`` - a PostgreSQL DSN, e.g.
  ``postgresql://taskflow:taskflow@localhost:5432/taskflow_contract``;
* ``TASKFLOW_TEST_REDIS_URL`` - a Redis URL, e.g.
  ``redis://localhost:6379/0``.

A live test skips when its URL is unset. With ``TASKFLOW_REQUIRE_LIVE_SERVICES=1``
it fails instead, so that CI cannot lose this coverage unnoticed.

CI selects live tests by their ``redis`` and ``postgres`` markers, so a test
that asks for a service without carrying its marker always fails.

Both URLs must point at disposable test instances: the helpers truncate the
``tf_*`` tables and remove the keys they create.
"""

from __future__ import annotations

import importlib.util
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

POSTGRES_URL_ENV = "TASKFLOW_TEST_POSTGRES_URL"
REDIS_URL_ENV = "TASKFLOW_TEST_REDIS_URL"
REQUIRE_ENV = "TASKFLOW_REQUIRE_LIVE_SERVICES"

# The test being set up or run; maintained by tests/conftest.py.
current_test: pytest.Item | None = None


def postgres_url() -> str | None:
    """The PostgreSQL DSN for live tests, or ``None`` when not configured."""
    return os.environ.get(POSTGRES_URL_ENV) or None


def redis_url() -> str | None:
    """The Redis URL for live tests, or ``None`` when not configured."""
    return os.environ.get(REDIS_URL_ENV) or None


def _require(marker: str, url: str | None, url_env: str, *drivers: str) -> str:
    if current_test is None or current_test.get_closest_marker(marker) is None:
        pytest.fail(f"mark this test with pytest.mark.{marker}: CI selects live tests by marker")
    missing = [name for name in drivers if importlib.util.find_spec(name) is None]
    if url is not None and not missing:
        return url
    reason = f"set {url_env} to run live {marker} tests" if url is None else f"install {missing}"
    if os.environ.get(REQUIRE_ENV) == "1":
        pytest.fail(f"{REQUIRE_ENV}=1: {reason}", pytrace=False)
    pytest.skip(reason)


def require_postgres() -> str:
    """Return the PostgreSQL DSN or skip the test when it is not configured."""
    return _require("postgres", postgres_url(), POSTGRES_URL_ENV, "psycopg", "psycopg_pool")


def require_redis() -> str:
    """Return the Redis URL or skip the test when it is not configured."""
    return _require("redis", redis_url(), REDIS_URL_ENV, "redis")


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
