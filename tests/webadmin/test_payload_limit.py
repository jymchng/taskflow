"""Oversized task arguments are a 422 on every endpoint that creates work."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import FastAPI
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


@pytest.mark.parametrize("path", ["/api/submissions", "/api/schedules"])
@pytest.mark.parametrize("chunked", [False, True])
def test_oversized_body_is_refused_before_it_is_read(
    client: TestClient, path: str, chunked: bool
) -> None:
    client.app.state.service.scheduler.config.payload_max_bytes = 1_000
    sent = 0

    def chunks() -> Iterator[bytes]:
        nonlocal sent
        for _ in range(100):
            sent += 1
            yield b" " * 10_000

    headers = {"Content-Type": "application/json"}
    if not chunked:
        headers["Content-Length"] = "1000000"
    response = client.post(path, content=chunks(), headers=headers)

    assert response.status_code == 413, response.text
    assert response.json()["error"]["code"] == "payload_too_large"


async def test_reading_stops_at_the_body_limit(app: FastAPI) -> None:
    """The rest of an oversized body is never asked for."""
    asked = 0

    async def receive() -> dict[str, Any]:
        nonlocal asked
        asked += 1
        return {"type": "http.request", "body": b" " * 1_000_000, "more_body": asked < 20}

    sent: list[dict[str, Any]] = []

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/api/submissions",
        "raw_path": b"/api/submissions",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", b"application/json")],
        "client": ("127.0.0.1", 1),
        "server": ("testserver", 80),
    }
    await asyncio.wait_for(app(scope, receive, send), 60)

    assert sent[0]["status"] == 413
    assert asked < 10


def test_the_body_limit_leaves_room_for_escaped_text(client: TestClient) -> None:
    """Text within payload_max_bytes passes, even with every character escaped."""
    client.app.state.service.scheduler.config.payload_max_bytes = 300_000
    text = "\u00e9" * 140_000  # 280,000 bytes in UTF-8, 840,000 as \\u00e9
    body = json.dumps({"task_name": "record", "args": ["/dev/null", text]})
    assert len(body) > 840_000
    response = client.post(
        "/api/submissions", content=body, headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 201, response.text


@pytest.mark.parametrize("field", ["args", "kwargs"])
def test_too_deeply_nested_arguments_are_refused(client: TestClient, field: str) -> None:
    value: Any = 1
    for _ in range(60):
        value = [value]
    arguments: Any = [value] if field == "args" else {"path": "x", "value": value}
    body = {"task_name": "record", field: arguments}

    for path, extra in (
        ("/api/submissions", {}),
        ("/api/schedules", {"trigger": INTERVAL}),
        ("/api/schedules", {"trigger": ONCE}),
    ):
        response = client.post(path, json={**body, **extra})
        assert response.status_code == 422, response.text
        error = response.json()["error"]
        assert error["code"] == "validation_error"
        assert "nesting depth" in error["message"]
    assert client.get("/api/runs").json()["data"] == []
    assert client.get("/api/schedules").json()["data"] == []
