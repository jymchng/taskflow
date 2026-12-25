"""Fixtures for the web console API tests."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from taskflow import task
from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings


@task(name="record", description="Append a value to a log file.")
async def record(path: str, value: str = "tick") -> str:
    """Append ``value`` to ``path`` so tests can prove the run executed."""
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(f"{value}\n")
    return value


@task(name="explode", description="Always fails (error-path tests).")
async def explode() -> None:
    """Raise so the run is recorded as failed."""
    raise RuntimeError("boom")


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(data_dir=tmp_path / "data", tick_interval=0.05)


@pytest.fixture
def app(settings: Settings) -> FastAPI:
    return create_app(settings, tasks=[record, explode])


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app, base_url="http://localhost") as test_client:
        yield test_client


@pytest.fixture
def wait_for() -> Callable[..., None]:
    def _wait(
        predicate: Callable[[], bool],
        *,
        timeout: float = 8.0,
        message: str = "condition",
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        raise AssertionError(f"timed out after {timeout}s waiting for {message}")

    return _wait
