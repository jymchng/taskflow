"""Oversized task arguments are a 422 on every endpoint that creates work."""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

BIG = "x" * 5_000
INTERVAL = {"kind": "interval", "seconds": 3600}
ONCE = {"kind": "once", "run_at": "2090-01-01T00:00:00Z"}


def _assert_refused(response: Any) -> None:
    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == "payload_too_large"
    assert "exceeding payload_max_bytes=1000" in error["message"]
    assert error["hint"]


def test_oversized_payload_is_refused(client: TestClient) -> None:
    config = client.app.state.service.scheduler.config
    body = {"task_name": "record", "args": [BIG]}
    stored = client.post("/api/schedules", json={**body, "trigger": INTERVAL}).json()["id"]
    config.payload_max_bytes = 1_000

    _assert_refused(client.post("/api/submissions", json=body))
    _assert_refused(client.post("/api/schedules", json={**body, "trigger": INTERVAL}))
    _assert_refused(client.post("/api/schedules", json={**body, "trigger": ONCE}))
    _assert_refused(client.post(f"/api/schedules/{stored}/run-now"))
    assert client.get("/api/runs").json()["data"] == []
    assert len(client.get("/api/schedules").json()["data"]) == 1
