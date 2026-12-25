"""With an API token configured, every request that can change something needs it."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.testclient import TestClient

from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings

TOKEN = "test-api-token"
READS = {"GET", "HEAD", "OPTIONS"}
INTERVAL = {"task_name": "ping", "trigger": {"kind": "interval", "seconds": 3600}}
CREDENTIALS = [
    pytest.param({}, 401, "authentication_required", id="none"),
    pytest.param({"Authorization": "Bearer nope"}, 403, "invalid_token", id="wrong"),
    pytest.param({"X-API-Key": "nope"}, 403, "invalid_token", id="wrong-key"),
    pytest.param({"Authorization": f"{TOKEN} x"}, 401, "invalid_auth_scheme", id="no-scheme"),
]


def _app(tmp_path: Path, **options: Any) -> FastAPI:
    return create_app(Settings(data_dir=tmp_path / "data", tick_interval=0.05, **options))


@pytest.fixture
def client(tmp_path: Path) -> Iterator[TestClient]:
    app = _app(tmp_path, api_token=TOKEN, cors_origins=("https://console.example",))
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def schedule(client: TestClient) -> dict[str, Any]:
    created = client.post(
        "/api/schedules", json=INTERVAL, headers={"Authorization": f"Bearer {TOKEN}"}
    )
    assert created.status_code == 201, created.text
    return created.json()


def _operations(app: Any) -> list[tuple[str, str]]:
    """Every (method, path) the application serves, submissions included."""
    found = [
        (method, route.path.replace("{", "").replace("}", ""))
        for route in iter_route_contexts(app.routes)
        if isinstance(route.original_route, APIRoute)
        for method in route.methods or ()
    ]
    assert len(found) > 15
    return found


@pytest.mark.parametrize(("headers", "status", "code"), CREDENTIALS)
def test_every_change_needs_the_token(
    client: TestClient,
    schedule: dict[str, Any],
    caplog: pytest.LogCaptureFixture,
    headers: dict[str, str],
    status: int,
    code: str,
) -> None:
    caplog.set_level(logging.DEBUG)
    changes = [(m, p) for m, p in _operations(client.app) if m not in READS]
    assert ("POST", "/api/schedules") in changes
    for method, path in changes:
        path = path.replace("schedule_id", schedule["id"])
        # The body is not even JSON: credentials are checked before it is read.
        response = client.request(method, path, content=b"{", headers=headers)
        assert response.status_code == status, f"{method} {path}: {response.text}"
        assert response.json()["error"]["code"] == code, f"{method} {path}"
        assert TOKEN not in response.text
    assert client.get("/api/schedules").json()["data"] == [schedule]
    assert client.get("/api/runs").json()["data"] == []
    assert TOKEN not in caplog.text


def test_viewing_stays_open_except_for_submissions(client: TestClient) -> None:
    for method, path in _operations(client.app):
        if method != "GET":
            continue
        expected = path.startswith("/api/submissions")
        assert (client.get(path).status_code == 401) is expected, path


@pytest.mark.parametrize("headers", [{"Authorization": f"Bearer {TOKEN}"}, {"X-API-Key": TOKEN}])
def test_changes_work_with_the_token(
    client: TestClient, schedule: dict[str, Any], headers: dict[str, str]
) -> None:
    path = f"/api/schedules/{schedule['id']}"
    assert client.patch(path, json={"enabled": False}, headers=headers).status_code == 200
    assert client.post(f"{path}/resume", headers=headers).status_code == 200
    assert client.post(f"{path}/pause", headers=headers).status_code == 200
    assert client.post(f"{path}/run-now", headers=headers).status_code == 202
    assert client.delete(path, headers=headers).status_code == 204


def test_without_a_configured_token_changes_stay_open(tmp_path: Path) -> None:
    with TestClient(_app(tmp_path), base_url="http://localhost") as client:
        assert client.post("/api/schedules", json=INTERVAL).status_code == 201


def test_a_console_on_another_origin_can_read_the_refusal(client: TestClient) -> None:
    origin = {"Origin": "https://console.example"}
    refused = client.post("/api/schedules", json=INTERVAL, headers=origin)
    assert refused.status_code == 401
    assert refused.headers["access-control-allow-origin"] == origin["Origin"]
    preflight = client.options(
        "/api/schedules",
        headers={
            **origin,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type",
        },
    )
    assert preflight.status_code == 200


def test_the_rule_holds_under_a_mount_and_leaves_other_routes_alone(tmp_path: Path) -> None:
    app = _app(tmp_path, api_token=TOKEN)

    @app.post("/hook")
    async def hook() -> str:
        return "ok"

    outer = FastAPI()
    outer.mount("/console", app)
    client = TestClient(outer)
    assert client.post("/console/api/schedules", json=INTERVAL).status_code == 401
    assert client.post("/console/hook").status_code == 200


def test_openapi_documents_the_token(client: TestClient) -> None:
    schema = client.get("/api/openapi.json").json()
    for path, operations in schema["paths"].items():
        for method, operation in operations.items():
            needs_token = method != "get" or path.startswith("/api/submissions")
            assert ("security" in operation) is needs_token, f"{method} {path}"
            assert ({"401", "403"} <= operation["responses"].keys()) is needs_token


@pytest.mark.parametrize(
    ("host", "token", "warns"),
    [
        ("0.0.0.0", None, True),
        ("::", None, True),
        ("192.168.1.5", None, True),
        ("0.0.0.0", TOKEN, False),
        ("127.0.0.1", None, False),
        ("::1", None, False),
        ("localhost", None, False),
    ],
)
@pytest.mark.parametrize("command", ["module", "cli"])
def test_serving_others_without_a_token_warns(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
    command: str,
    host: str,
    token: str | None,
    warns: bool,
) -> None:
    from taskflow.cli.main import main as cli
    from taskflow.webadmin.__main__ import main as module

    monkeypatch.setattr("uvicorn.run", lambda *args, **kwargs: None)
    monkeypatch.setenv("TASKFLOW_WEBADMIN_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("TASKFLOW_WEBADMIN_HOST", host)
    monkeypatch.setenv("TASKFLOW_WEBADMIN_API_TOKEN", token or "")
    if command == "cli":
        assert cli(["web", "serve", "--host", host]) == 0
    else:
        module()
    assert ("without an API token" in caplog.text) is warns
    assert TOKEN not in caplog.text
