"""Every API input that takes a queue name rejects an invalid one with a 422."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

INVALID = ["bad queue!/", "", " ", "x" * 101, "jobs\n", "naïve"]
VALID = ["reports", "a.B_c-9", "x" * 100]
TRIGGER = {"kind": "interval", "seconds": 3600}


def _assert_422(response: Any) -> None:
    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"]
    assert "queue" in error["hint"]
    assert "invalid queue name" in error["hint"]


def _create(client: TestClient, **extra: Any) -> Any:
    return client.post(
        "/api/schedules",
        json={"task_name": "record", "args": ["x"], "trigger": TRIGGER, **extra},
    )


@pytest.fixture
def stored_bad(client: TestClient) -> str:
    """A schedule saved with an invalid queue name before the API checked it."""
    schedule_id = _create(client).json()["id"]
    persistence = client.app.state.service.scheduler.persistence

    async def corrupt() -> None:
        record = await persistence.get_schedule(schedule_id)
        record.queue = "bad queue!/"
        await persistence.save_schedule(record)

    client.portal.call(corrupt)
    return schedule_id


@pytest.mark.parametrize("name", INVALID)
def test_create_schedule_rejects_invalid_queue(client: TestClient, name: str) -> None:
    _assert_422(_create(client, queue=name))
    assert client.get("/api/schedules").json()["data"] == []


@pytest.mark.parametrize("name", INVALID)
@pytest.mark.parametrize("extra", [{}, {"trigger": TRIGGER}], ids=["queue", "queue+trigger"])
def test_patch_schedule_rejects_invalid_queue(client: TestClient, name: str, extra: dict) -> None:
    schedule_id = _create(client, queue="reports").json()["id"]
    _assert_422(client.patch(f"/api/schedules/{schedule_id}", json={"queue": name, **extra}))
    assert client.get(f"/api/schedules/{schedule_id}").json()["queue"] == "reports"


@pytest.mark.parametrize("name", INVALID)
def test_submission_rejects_invalid_queue(client: TestClient, name: str) -> None:
    payload = {"task_name": "record", "args": ["x"], "queue": name}
    _assert_422(client.post("/api/submissions", json=payload))


@pytest.mark.parametrize("name", VALID)
def test_valid_queue_is_accepted(client: TestClient, name: str) -> None:
    created = _create(client, queue=name)
    assert created.status_code == 201, created.text
    assert created.json()["queue"] == name
    path = f"/api/schedules/{created.json()['id']}"
    assert client.patch(path, json={"queue": name}).status_code == 200
    payload = {"task_name": "record", "args": ["x"], "delay": 3600, "queue": name}
    assert client.post("/api/submissions", json=payload).status_code == 201


def test_missing_queue_uses_the_default(client: TestClient) -> None:
    assert _create(client).json()["queue"] == "default"
    created = _create(client, queue=None).json()
    assert created["queue"] == "default"
    patched = client.patch(f"/api/schedules/{created['id']}", json={"queue": None})
    assert patched.json()["queue"] == "default"


def test_stored_invalid_queue_can_be_opened_and_paused(client: TestClient, stored_bad: str) -> None:
    path = f"/api/schedules/{stored_bad}"
    assert client.get(path).json()["queue"] == "bad queue!/"
    assert [s["id"] for s in client.get("/api/schedules").json()["data"]] == [stored_bad]
    assert client.post(f"{path}/pause").json()["status"] == "paused"
    assert client.post(f"{path}/resume").json()["status"] == "active"
    assert client.patch(path, json={"enabled": False}).json()["status"] == "paused"
    assert client.patch(path, json={"description": "x"}).json()["description"] == "x"


@pytest.mark.parametrize("extra", [{}, {"trigger": TRIGGER}], ids=["queue", "queue+trigger"])
def test_stored_invalid_queue_can_be_corrected(
    client: TestClient, stored_bad: str, extra: dict
) -> None:
    path = f"/api/schedules/{stored_bad}"
    response = client.patch(path, json={"queue": "reports", **extra})
    assert response.status_code == 200, response.text
    assert client.get(path).json()["queue"] == "reports"


def test_openapi_documents_the_queue_pattern(client: TestClient) -> None:
    schemas = client.get("/api/openapi.json").json()["components"]["schemas"]
    for model in ("ScheduleCreate", "SchedulePatch", "SubmissionCreate"):
        string = schemas[model]["properties"]["queue"]["anyOf"][0]
        assert string == {"type": "string", "pattern": "^[A-Za-z0-9_.-]{1,100}$"}
