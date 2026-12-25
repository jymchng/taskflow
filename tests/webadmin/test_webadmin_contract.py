"""Contract tests: OpenAPI document, list pagination and the error envelope."""

from __future__ import annotations

from collections.abc import Callable

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _create_intervals(client: TestClient, count: int) -> list[str]:
    ids: list[str] = []
    for _ in range(count):
        response = client.post(
            "/api/schedules",
            json={"task_name": "record", "trigger": {"kind": "interval", "seconds": 3600}},
        )
        assert response.status_code == 201, response.text
        ids.append(response.json()["id"])
    return ids


def test_openapi_document_is_served(client: TestClient) -> None:
    response = client.get("/api/openapi.json")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    schema = response.json()
    assert schema["openapi"].startswith("3.")
    assert schema["info"]["title"]

    paths = schema["paths"]
    for path in ("/api/health", "/api/schedules", "/api/runs", "/api/stats"):
        assert path in paths, path

    run_params = {param["name"]: param for param in paths["/api/runs"]["get"]["parameters"]}
    assert {"limit", "offset", "schedule_id", "status"} <= set(run_params)
    assert run_params["limit"]["schema"]["maximum"] == 500
    assert run_params["offset"]["schema"]["minimum"] == 0

    # The pagination and error envelopes are part of the published contract.
    schemas = schema["components"]["schemas"]
    for name in ("PageMeta", "SchedulePage", "RunPage", "ErrorResponse"):
        assert name in schemas, name


def test_interactive_docs_are_served(client: TestClient) -> None:
    response = client.get("/api/docs")
    assert response.status_code == 200
    assert "swagger" in response.text.lower()


def test_schedule_pagination(client: TestClient) -> None:
    ids = _create_intervals(client, 3)

    first = client.get("/api/schedules", params={"limit": 2})
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["meta"] == {"limit": 2, "offset": 0, "total": 3}
    assert len(first_body["data"]) == 2

    second = client.get("/api/schedules", params={"limit": 2, "offset": 2})
    assert second.status_code == 200
    second_body = second.json()
    assert second_body["meta"] == {"limit": 2, "offset": 2, "total": 3}
    assert len(second_body["data"]) == 1

    seen = {item["id"] for item in first_body["data"] + second_body["data"]}
    assert seen == set(ids)


def test_run_pagination_and_total(
    client: TestClient,
    wait_for: Callable[..., None],
) -> None:
    schedule_id = _create_intervals(client, 1)[0]
    run_ids = [
        client.post(f"/api/schedules/{schedule_id}/run-now").json()["id"] for _ in range(3)
    ]

    def three_runs() -> bool:
        response = client.get(
            "/api/runs", params={"schedule_id": schedule_id, "limit": 10}
        )
        return response.status_code == 200 and response.json()["meta"]["total"] == 3

    wait_for(three_runs, message="three runs to be recorded")

    first = client.get("/api/runs", params={"schedule_id": schedule_id, "limit": 2})
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["meta"] == {"limit": 2, "offset": 0, "total": 3}
    assert len(first_body["data"]) == 2

    second = client.get(
        "/api/runs", params={"schedule_id": schedule_id, "limit": 2, "offset": 2}
    )
    second_body = second.json()
    assert second_body["meta"] == {"limit": 2, "offset": 2, "total": 3}
    assert len(second_body["data"]) == 1

    seen = {item["id"] for item in first_body["data"] + second_body["data"]}
    assert seen == set(run_ids)


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 501},
        {"limit": "many"},
        {"offset": -1},
    ],
)
def test_invalid_pagination_uses_error_envelope(
    client: TestClient, params: dict[str, object]
) -> None:
    for path in ("/api/schedules", "/api/runs"):
        response = client.get(path, params=params)
        assert response.status_code == 422, (path, response.text)
        body = response.json()
        assert set(body) == {"error"}
        assert body["error"]["code"] == "validation_error"
        assert body["error"]["message"]
        assert body["error"]["hint"]


def test_framework_errors_use_error_envelope(client: TestClient) -> None:
    cases = [
        ("GET", "/api/does-not-exist", 404, "not_found"),
        ("PUT", "/api/health", 405, "method_not_allowed"),
    ]
    for method, path, status, code in cases:
        response = client.request(method, path)
        assert response.status_code == status, (method, path, response.text)
        assert response.headers["content-type"].startswith("application/json")
        body = response.json()
        assert set(body) == {"error"}
        assert body["error"]["code"] == code
        assert body["error"]["message"]


def test_malformed_json_uses_error_envelope(client: TestClient) -> None:
    response = client.post(
        "/api/schedules",
        content="{not json",
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_unhandled_errors_use_error_envelope(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom() -> list[object]:
        raise RuntimeError("kaboom")

    monkeypatch.setattr(app.state.service, "list_tasks", boom)
    with TestClient(app, base_url="http://localhost", raise_server_exceptions=False) as client:
        response = client.get("/api/tasks")
    assert response.status_code == 500
    body = response.json()
    assert body["error"]["code"] == "internal_error"
    assert body["error"]["message"]
