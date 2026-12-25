"""Pytest configuration shared across the suite."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from tests.contract import services
from tests.fixtures.helpers import Sandbox, fast_config


def pytest_configure(config) -> None:
    config.addinivalue_line("markers", "redis: requires Redis support (fakeredis or live)")
    config.addinivalue_line("markers", "postgres: requires a live PostgreSQL server")


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item: pytest.Item) -> None:
    services.current_test = item


@pytest.fixture
async def memory_sandbox():
    """A fresh in-memory Scheduler + Worker."""
    async with Sandbox() as sandbox:
        yield sandbox


@pytest.fixture
async def sqlite_sandbox(tmp_path):
    """A SQLite-backed Scheduler + Worker sharing one database file."""
    from taskflow.backends.sqlite import (
        SQLiteCoordination,
        SQLitePersistence,
        SQLiteQueue,
        SQLiteResultStore,
    )
    from taskflow.scheduler.scheduler import Scheduler

    path = tmp_path / "taskflow.sqlite3"
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False),
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    )
    async with Sandbox(scheduler=scheduler, lease_seconds=3.0) as sandbox:
        yield sandbox
