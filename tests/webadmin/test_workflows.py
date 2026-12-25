"""Workflow list/detail/graph endpoints of the web console API."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from taskflow.config.settings import SchedulerConfig
from taskflow.scheduler.scheduler import Scheduler
from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings


def _document(
    workflow_id: str,
    *,
    name: str,
    status: str,
    steps: list[dict[str, Any]],
    states: dict[str, dict[str, Any]],
    version: int = 1,
) -> dict[str, Any]:
    """A persisted workflow document shaped like the runtime writes it."""
    return {
        "id": workflow_id,
        "definition": {
            "name": name,
            "version": version,
            "description": None,
            "steps": steps,
            "inputs": [],
        },
        "state": {"steps": states},
        "status": status,
    }


def _seed(client: TestClient, *documents: dict[str, Any]) -> None:
    """Persist workflow documents through the running app's scheduler."""
    persistence = client.app.state.service.scheduler.persistence
    assert client.portal is not None
    for document in documents:
        client.portal.call(persistence.save_workflow_state, document["id"], document)


def _running() -> dict[str, Any]:
    return _document(
        "wf_running",
        name="order-flow",
        status="running",
        version=2,
        steps=[
            {"name": "create_order", "task": "wf.create_order", "depends_on": []},
            {
                "name": "charge_payment",
                "task": "wf.charge_payment",
                "depends_on": ["create_order"],
            },
            {"name": "notify", "task": "wf.notify", "depends_on": ["charge_payment"]},
        ],
        states={
            "create_order": {"status": "succeeded", "invocation_id": "inv_1", "error": None},
            "charge_payment": {"status": "running", "invocation_id": "inv_2", "error": None},
            "notify": {"status": "pending", "invocation_id": None, "error": None},
        },
    )


def _completed() -> dict[str, Any]:
    return _document(
        "wf_completed",
        name="report-flow",
        status="completed",
        steps=[{"name": "build", "task": "wf.build", "depends_on": []}],
        states={"build": {"status": "succeeded", "invocation_id": "inv_3", "error": None}},
    )


def _failed() -> dict[str, Any]:
    return _document(
        "wf_failed",
        name="report-flow",
        status="failed",
        steps=[{"name": "build", "task": "wf.build", "depends_on": []}],
        states={
            "build": {
                "status": "failed",
                "invocation_id": "inv_4",
                "error": "RuntimeError: boom",
            }
        },
    )


def test_workflow_list_is_empty_by_default(client: TestClient) -> None:
    response = client.get("/api/workflows")
    assert response.status_code == 200, response.text
    assert response.json() == {
        "data": [],
        "meta": {"limit": 50, "offset": 0, "total": 0},
    }


def test_workflow_list_and_status_filter(client: TestClient) -> None:
    _seed(client, _running(), _completed(), _failed())

    listing = client.get("/api/workflows")
    assert listing.status_code == 200, listing.text
    body = listing.json()
    assert body["meta"] == {"limit": 50, "offset": 0, "total": 3}
    by_id = {item["id"]: item for item in body["data"]}
    assert set(by_id) == {"wf_running", "wf_completed", "wf_failed"}
    assert by_id["wf_running"]["name"] == "order-flow"
    assert by_id["wf_running"]["version"] == 2
    assert by_id["wf_running"]["status"] == "running"
    assert by_id["wf_running"]["step_count"] == 3
    assert by_id["wf_running"]["steps_by_status"] == {
        "succeeded": 1,
        "running": 1,
        "pending": 1,
    }

    for status, expected in (
        ("running", ["wf_running"]),
        ("completed", ["wf_completed"]),
        ("failed", ["wf_failed"]),
    ):
        filtered = client.get("/api/workflows", params={"status": status})
        assert filtered.status_code == 200, filtered.text
        page = filtered.json()
        assert [item["id"] for item in page["data"]] == expected
        assert page["meta"]["total"] == 1

    empty = client.get("/api/workflows", params={"status": "suspended"})
    assert empty.status_code == 200
    assert empty.json() == {"data": [], "meta": {"limit": 50, "offset": 0, "total": 0}}


def test_workflow_list_pagination_meta(client: TestClient) -> None:
    _seed(client, _running(), _completed(), _failed())

    first = client.get("/api/workflows", params={"limit": 2})
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["meta"] == {"limit": 2, "offset": 0, "total": 3}
    assert len(first_body["data"]) == 2

    second = client.get("/api/workflows", params={"limit": 2, "offset": 2})
    assert second.status_code == 200
    second_body = second.json()
    assert second_body["meta"] == {"limit": 2, "offset": 2, "total": 3}
    assert len(second_body["data"]) == 1

    seen = {item["id"] for item in first_body["data"] + second_body["data"]}
    assert seen == {"wf_running", "wf_completed", "wf_failed"}


def test_workflow_detail(client: TestClient) -> None:
    _seed(client, _running(), _failed())

    response = client.get("/api/workflows/wf_running")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["id"] == "wf_running"
    assert body["name"] == "order-flow"
    assert body["version"] == 2
    assert body["status"] == "running"
    assert body["step_count"] == 3
    assert body["steps_by_status"] == {"succeeded": 1, "running": 1, "pending": 1}
    assert body["steps"]["create_order"] == {
        "status": "succeeded",
        "invocation_id": "inv_1",
        "error": None,
        "compensation_status": None,
        "fanout": [],
    }
    assert body["steps"]["charge_payment"]["status"] == "running"
    assert body["steps"]["notify"]["status"] == "pending"

    failed = client.get("/api/workflows/wf_failed").json()
    assert failed["steps"]["build"]["status"] == "failed"
    assert failed["steps"]["build"]["error"] == "RuntimeError: boom"


def test_workflow_detail_and_graph_404(client: TestClient) -> None:
    for path in ("/api/workflows/wf_missing", "/api/workflows/wf_missing/graph"):
        response = client.get(path)
        assert response.status_code == 404, (path, response.text)
        error = response.json()["error"]
        assert error["code"] == "workflow_not_found"
        assert error["hint"] == "GET /api/workflows lists recorded workflows"


def test_workflow_graph_nodes_and_edges(client: TestClient) -> None:
    _seed(client, _running())

    response = client.get("/api/workflows/wf_running/graph")
    assert response.status_code == 200, response.text
    graph = response.json()
    assert graph["workflow_id"] == "wf_running"
    assert graph["name"] == "order-flow"
    assert graph["version"] == 2
    assert graph["status"] == "running"

    nodes = {node["name"]: node for node in graph["nodes"]}
    assert list(nodes) == ["create_order", "charge_payment", "notify"]
    assert nodes["create_order"]["status"] == "succeeded"
    assert nodes["charge_payment"]["status"] == "running"
    assert nodes["charge_payment"]["depends_on"] == ["create_order"]
    assert nodes["notify"]["status"] == "pending"
    assert graph["edges"] == [
        {"from": "create_order", "to": "charge_payment"},
        {"from": "charge_payment", "to": "notify"},
    ]


def test_workflow_invalid_status_and_pagination(client: TestClient) -> None:
    invalid = client.get("/api/workflows", params={"status": "bogus"})
    assert invalid.status_code == 422
    error = invalid.json()["error"]
    assert error["code"] == "invalid_status"
    assert "running" in error["hint"]

    assert client.get("/api/workflows", params={"limit": 0}).status_code == 422
    assert client.get("/api/workflows", params={"offset": -1}).status_code == 422


def test_workflow_with_values_json_lacks_stays_readable(client: TestClient) -> None:
    """Bytes, datetimes and the like in a workflow must not break its pages."""
    document = _running()
    values = [b"\xff\x00", datetime(2027, 1, 1, tzinfo=UTC), (1, 2), float("inf")]
    document["definition"]["inputs"] = values
    document["definition"]["steps"][0]["args"] = values
    document["state"]["steps"]["charge_payment"]["event_payload"] = {"values": values}
    document["state"]["steps"]["notify"]["fanout"] = [
        {"name": f"notify#{n}", "status": "pending", "invocation_id": None, "item": value}
        for n, value in enumerate(values)
    ]
    _seed(client, document)
    assert client.get("/api/workflows").json()["data"][0]["id"] == "wf_running"
    detail = client.get("/api/workflows/wf_running")
    assert detail.status_code == 200, detail.text
    graph = client.get("/api/workflows/wf_running/graph")
    assert graph.status_code == 200, graph.text
    [_, _, notify] = graph.json()["nodes"]
    assert [member["name"] for member in notify["fanout"]] == [f"notify#{n}" for n in range(4)]


def test_workflow_responses_match_on_memory_and_sqlite(client: TestClient, tmp_path: Path) -> None:
    """The memory backend serves the same workflow pages as SQLite."""
    memory_app = create_app(
        Settings(data_dir=tmp_path / "memory"),
        scheduler=Scheduler(config=SchedulerConfig(builtin_worker=False)),
    )
    with TestClient(
        memory_app, base_url="http://localhost", raise_server_exceptions=False
    ) as memory_client:
        for document in (_running(), _completed(), _failed()):
            _seed(client, document)
            _seed(memory_client, document)
            time.sleep(0.01)  # distinct SQLite creation times
        for target in (client, memory_client):
            _seed(target, _running())  # an update keeps the position

        listed = memory_client.get("/api/workflows")
        assert listed.status_code == 200, listed.text
        assert [item["id"] for item in listed.json()["data"]] == [
            "wf_failed",
            "wf_completed",
            "wf_running",
        ]
        for path in (
            "/api/workflows",
            "/api/workflows?status=completed",
            "/api/workflows?limit=1&offset=1",
            "/api/workflows/wf_running",
            "/api/workflows/wf_running/graph",
        ):
            memory, sqlite = memory_client.get(path), client.get(path)
            assert (memory.status_code, memory.json()) == (sqlite.status_code, sqlite.json()), path
