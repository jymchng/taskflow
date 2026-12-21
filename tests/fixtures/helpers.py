"""Shared test fixtures and helpers."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from taskflow.config.settings import SchedulerConfig
from taskflow.scheduler.scheduler import Scheduler
from taskflow.worker.worker import Worker

TEST_TIMEOUT = 10.0


def fast_config(**overrides: Any) -> SchedulerConfig:
    """Scheduler config tuned for fast, deterministic tests."""
    base = dict(
        tick_interval=0.05,
        queue_recovery_interval=0.1,
        cleanup_interval=3600.0,
        worker_heartbeat_timeout=30.0,
        misfire_grace_seconds=0.5,
        result_poll_interval=0.02,
    )
    base.update(overrides)
    return SchedulerConfig(**base)


class Sandbox:
    """A started Scheduler plus a running Worker, for end-to-end tests."""

    def __init__(
        self,
        *,
        scheduler: Scheduler | None = None,
        queues: tuple[str, ...] = ("default",),
        concurrency: int = 8,
        lease_seconds: float = 5.0,
        worker: bool = True,
        adaptive: Any = None,
    ) -> None:
        self.scheduler = scheduler or Scheduler(config=fast_config(builtin_worker=False))
        self._queues = queues
        self._concurrency = concurrency
        self._lease = lease_seconds
        self._with_worker = worker
        self._adaptive = adaptive
        self.worker: Worker | None = None

    async def __aenter__(self) -> Sandbox:
        await self.scheduler.start()
        if self._with_worker:
            self.worker = Worker(
                scheduler=self.scheduler,
                queues=self._queues,
                concurrency=self._concurrency,
                adaptive=self._adaptive,
                lease_seconds=self._lease,
                heartbeat_interval=1.0,
                poll_timeout=0.02,
                drain_grace=2.0,
            )
            await self.worker.start()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        if self.worker is not None:
            await self.worker.stop(grace=2.0)
        await self.scheduler.stop(grace=2.0)

    async def wait_for(
        self, predicate: Callable[[], Awaitable[bool]], *, timeout: float = TEST_TIMEOUT
    ) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            if await predicate():
                return
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError("condition not met within test timeout")
            await asyncio.sleep(0.02)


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
