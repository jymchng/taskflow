"""Schedule arguments reach the task, whatever they are called."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskflow import task
from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings

#: Names that also mean something to the scheduler's own methods.
KWARGS: dict[str, Any] = {
    "self": "a",
    "task": "b",
    "args": [1],
    "kwargs": {"k": 1},
    "run_at": "c",
    "at": "d",
    "misfire_policy": "e",
    "queue": "f",
    "correlation_id": "g",
    "tenant": "h",
    "tags": ["i"],
    "description": "j",
    "every": 2,
    "cron": "k",
    "timezone": "l",
    "options": {"m": 1},
    "delay": 3,
    "timeout": 4,
}

TRIGGERS = [
    pytest.param({"kind": "once", "run_at": "2099-01-01T00:00:00Z"}, id="once"),
    pytest.param({"kind": "interval", "seconds": 3600}, id="interval"),
    pytest.param({"kind": "cron", "expr": "0 0 1 1 *", "timezone": "UTC"}, id="cron"),
]


@pytest.fixture
def log(tmp_path: Path) -> Path:
    return tmp_path / "log.jsonl"


@pytest.fixture
def client(tmp_path: Path, log: Path) -> Iterator[TestClient]:
    @task(name="keep")
    async def keep(*positional: Any, **named: Any) -> None:
        with log.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps([list(positional), named]) + "\n")

    settings = Settings(data_dir=tmp_path / "data", tick_interval=0.05)
    with TestClient(create_app(settings, tasks=[keep]), base_url="http://localhost") as test_client:
        yield test_client


def _create(client: TestClient, trigger: dict[str, Any]) -> dict[str, Any]:
    response = client.post(
        "/api/schedules",
        json={
            "task_name": "keep",
            "trigger": trigger,
            "args": [0],
            "kwargs": KWARGS,
            "description": "the schedule's own",
        },
    )
    assert response.status_code == 201, response.text
    created: dict[str, Any] = response.json()
    assert created["description"] == "the schedule's own"
    assert created["queue"] == "default"
    return created


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_every_kwarg_reaches_the_task_when_run_now(
    client: TestClient, log: Path, wait_for: Callable[..., None], trigger: dict[str, Any]
) -> None:
    created = _create(client, trigger)
    assert client.post(f"/api/schedules/{created['id']}/run-now").status_code < 300
    wait_for(log.exists, message="the run")
    wait_for(lambda: log.read_text().endswith("\n"))
    assert json.loads(log.read_text()) == [[0], KWARGS]


def test_every_kwarg_reaches_the_task_when_a_once_schedule_fires(
    client: TestClient, log: Path, wait_for: Callable[..., None]
) -> None:
    run_at = datetime.now(UTC) + timedelta(seconds=0.3)
    _create(client, {"kind": "once", "run_at": run_at.isoformat()})
    wait_for(log.exists, message="the run")
    wait_for(lambda: log.read_text().endswith("\n"))
    assert json.loads(log.read_text()) == [[0], KWARGS]
