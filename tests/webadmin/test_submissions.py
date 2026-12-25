"""Remote submission API tests (auth, validation, status, cancel, list)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from taskflow import task
from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings

TOKEN = "test-api-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


@task(name="echo", description="Return the input repeated N times.")
async def echo(value: str, times: int = 1) -> str:
    return value * times


@task(name="boom", description="Always fails.")
async def boom() -> None:
    raise RuntimeError("boom")


@task(name="queuey", description="Has a parameter that collides with a dispatch option.")
async def queuey(queue: str = "default") -> str:
    return queue


@task(name="binary", description="Returns data JSON has no form for.")
async def binary(kind: str) -> object:
    results: dict[str, object] = {
        "bytes": b"\xff\x00",
        "bytearray": bytearray(b"\xff\x00"),
        "nested": {"name": "a.bin", "parts": [1, b"\xff\x00"]},
        "text": b"abc",
        "tuple": (1, "x"),
    }
    return results[kind]


@task(name="waits", description="Runs until it is cancelled.")
async def waits() -> None:
    await asyncio.Event().wait()


@task(name="reflect", description="Return the argument unchanged.")
async def reflect(value: object) -> object:
    return value


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(data_dir=tmp_path / "data", tick_interval=0.05, api_token=TOKEN)


@pytest.fixture
def app(settings: Settings) -> FastAPI:
    return create_app(settings, tasks=[echo, boom, queuey, binary, waits, reflect])


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


def _wait_settled(
    client: TestClient, submission_id: str, *, timeout: float = 8.0
) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"/api/submissions/{submission_id}", headers=AUTH)
        assert response.status_code == 200, response.text
        body = response.json()
        if body["status"] in ("succeeded", "failed", "cancelled", "timed_out"):
            return body
        time.sleep(0.02)
    raise AssertionError(f"submission {submission_id} did not settle in {timeout}s")


def test_requires_token(client: TestClient) -> None:
    missing = client.post("/api/submissions", json={"task_name": "echo", "args": ["x"]})
    assert missing.status_code == 401
    assert missing.json()["error"]["code"] == "authentication_required"

    wrong = client.post(
        "/api/submissions",
        json={"task_name": "echo", "args": ["x"]},
        headers={"Authorization": "Bearer nope"},
    )
    assert wrong.status_code == 403
    assert wrong.json()["error"]["code"] == "invalid_token"

    ok = client.post(
        "/api/submissions",
        json={"task_name": "echo", "args": ["x"]},
        headers={"X-API-Key": TOKEN},
    )
    assert ok.status_code == 201, ok.text


def test_submit_executes_and_exposes_result(client: TestClient) -> None:
    response = client.post(
        "/api/submissions",
        json={"task_name": "echo", "args": ["ab"], "kwargs": {"times": 3}},
        headers=AUTH,
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["id"] == body["invocation_id"]
    assert body["task_name"] == "echo"
    assert body["queue"] == "default"
    assert body["priority"] == 0
    assert body["submitted_at"] is not None
    assert body["status"] in ("queued", "claimed", "running", "succeeded")

    settled = _wait_settled(client, body["id"])
    assert settled["status"] == "succeeded"
    assert settled["result"] == "ababab"
    assert settled["error"] is None
    assert settled["started_at"] is not None
    assert settled["finished_at"] is not None


def test_unknown_task_is_rejected(client: TestClient) -> None:
    response = client.post(
        "/api/submissions", json={"task_name": "nope"}, headers=AUTH
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "unknown_task"


@pytest.mark.parametrize(
    "payload",
    [
        {"task_name": "echo"},  # missing required positional argument
        {"task_name": "echo", "args": ["x"], "kwargs": {"nope": 1}},  # unknown kwarg
        {"task_name": "echo", "args": ["x", "y", "z"]},  # too many positional
    ],
)
def test_arguments_must_bind(client: TestClient, payload: dict[str, object]) -> None:
    response = client.post("/api/submissions", json=payload, headers=AUTH)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_arguments"


def test_reserved_kwarg_is_rejected(client: TestClient) -> None:
    response = client.post(
        "/api/submissions",
        json={"task_name": "queuey", "kwargs": {"queue": "batch"}},
        headers=AUTH,
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "reserved_kwarg"


def test_idempotency_key_deduplicates(client: TestClient) -> None:
    payload = {
        "task_name": "echo",
        "args": ["once"],
        "idempotency_key": "same-key",
    }
    first = client.post("/api/submissions", json=payload, headers=AUTH)
    assert first.status_code == 201, first.text
    second = client.post("/api/submissions", json=payload, headers=AUTH)
    assert second.status_code == 200, second.text
    assert second.json()["id"] == first.json()["id"]

    other = client.post(
        "/api/submissions",
        json={**payload, "idempotency_key": "other-key"},
        headers=AUTH,
    )
    assert other.json()["id"] != first.json()["id"]


def test_failure_is_reported(client: TestClient) -> None:
    response = client.post(
        "/api/submissions", json={"task_name": "boom"}, headers=AUTH
    )
    assert response.status_code == 201, response.text
    settled = _wait_settled(client, response.json()["id"])
    assert settled["status"] == "failed"
    assert settled["result"] is None
    assert "boom" in str(settled["error"])


def test_list_filters(client: TestClient) -> None:
    ok = client.post(
        "/api/submissions", json={"task_name": "echo", "args": ["a"]}, headers=AUTH
    )
    bad = client.post("/api/submissions", json={"task_name": "boom"}, headers=AUTH)
    _wait_settled(client, ok.json()["id"])
    _wait_settled(client, bad.json()["id"])

    everything = client.get("/api/submissions", headers=AUTH)
    assert everything.status_code == 200
    assert len(everything.json()) == 2

    by_task = client.get("/api/submissions?task=echo", headers=AUTH).json()
    assert [item["task_name"] for item in by_task] == ["echo"]

    failed = client.get("/api/submissions?status=failed", headers=AUTH).json()
    assert [item["task_name"] for item in failed] == ["boom"]

    limited = client.get("/api/submissions?limit=1", headers=AUTH).json()
    assert len(limited) == 1

    invalid = client.get("/api/submissions?status=bogus", headers=AUTH)
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "invalid_status"


def test_list_offset_pages_through_submissions(client: TestClient) -> None:
    ids = []
    for index in range(3):
        response = client.post(
            "/api/submissions",
            json={"task_name": "echo", "args": [f"item-{index}"]},
            headers=AUTH,
        )
        assert response.status_code == 201, response.text
        ids.append(response.json()["id"])

    first = client.get("/api/submissions?limit=2&offset=0", headers=AUTH)
    second = client.get("/api/submissions?limit=2&offset=2", headers=AUTH)
    assert first.status_code == 200, first.text
    assert second.status_code == 200, second.text

    first_ids = [item["id"] for item in first.json()]
    second_ids = [item["id"] for item in second.json()]
    assert len(first_ids) == 2
    assert len(second_ids) == 1
    assert not set(first_ids) & set(second_ids)
    assert set(first_ids) | set(second_ids) == set(ids)

    beyond = client.get("/api/submissions?limit=2&offset=10", headers=AUTH)
    assert beyond.status_code == 200
    assert beyond.json() == []

    negative = client.get("/api/submissions?offset=-1", headers=AUTH)
    assert negative.status_code == 422


def test_cancel_pending_submission(client: TestClient) -> None:
    response = client.post(
        "/api/submissions",
        json={"task_name": "echo", "args": ["later"], "delay": 3600},
        headers=AUTH,
    )
    assert response.status_code == 201, response.text
    submission_id = response.json()["id"]

    cancelled = client.delete(f"/api/submissions/{submission_id}", headers=AUTH)
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["status"] == "cancelled"

    again = client.delete(f"/api/submissions/{submission_id}", headers=AUTH)
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "not_cancellable"


def _submit_running(client: TestClient) -> str:
    response = client.post("/api/submissions", json={"task_name": "waits"}, headers=AUTH)
    assert response.status_code == 201, response.text
    submission_id = response.json()["id"]
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        body = client.get(f"/api/submissions/{submission_id}", headers=AUTH).json()
        if body["status"] == "running":
            return submission_id
        time.sleep(0.02)
    raise AssertionError("the submission did not start")


def test_cancel_stops_a_submission_running_in_this_process(client: TestClient) -> None:
    submission_id = _submit_running(client)
    response = client.delete(f"/api/submissions/{submission_id}", headers=AUTH)
    assert response.status_code == 200, response.text
    assert _wait_settled(client, submission_id)["status"] == "cancelled"


def test_cancel_is_refused_while_another_process_runs_the_submission(
    app: FastAPI, client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    submission_id = _submit_running(client)

    async def not_here(execution_id: str) -> bool:
        return False

    with monkeypatch.context() as patch:
        patch.setattr(app.state.service.scheduler.executor, "cancel_execution", not_here)
        response = client.delete(f"/api/submissions/{submission_id}", headers=AUTH)
    assert response.status_code == 409, response.text
    error = response.json()["error"]
    assert error["code"] == "not_cancellable"
    assert "already running" in error["message"]
    assert "another process" in error["hint"]


def test_delay_queue_and_priority_are_recorded(client: TestClient) -> None:
    response = client.post(
        "/api/submissions",
        json={
            "task_name": "echo",
            "args": ["x"],
            "queue": "batch",
            "priority": 7,
            "delay": 3600,
        },
        headers=AUTH,
    )
    assert response.status_code == 201, response.text
    submission_id = response.json()["id"]
    info = client.get(f"/api/submissions/{submission_id}", headers=AUTH).json()
    assert info["queue"] == "batch"
    assert info["priority"] == 7
    # A delayed submission is queued but not yet claimable.
    assert info["status"] == "queued"
    client.delete(f"/api/submissions/{submission_id}", headers=AUTH)


def test_unknown_submission_is_404(client: TestClient) -> None:
    response = client.get("/api/submissions/inv_missing", headers=AUTH)
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "submission_not_found"


def test_open_access_when_no_token_configured(tmp_path: Path) -> None:
    app = create_app(Settings(data_dir=tmp_path / "open", tick_interval=0.05), tasks=[echo])
    with TestClient(app, base_url="http://localhost") as client:
        response = client.post(
            "/api/submissions", json={"task_name": "echo", "args": ["open"]}
        )
        assert response.status_code == 201, response.text


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("bytes", {"__tf": "bytes", "v": "/wA="}),
        ("bytearray", {"__tf": "bytearray", "v": "/wA="}),
        ("nested", {"name": "a.bin", "parts": [1, {"__tf": "bytes", "v": "/wA="}]}),
        # Encodable values keep their existing representation.
        ("text", "abc"),
        ("tuple", [1, "x"]),
    ],
)
def test_binary_results_do_not_break_submissions(app: FastAPI, kind: str, expected: object) -> None:
    with TestClient(app, raise_server_exceptions=False) as client:
        ids = []
        for payload in (
            {"task_name": "echo", "args": ["ok"]},
            {"task_name": "binary", "args": [kind]},
        ):
            created = client.post("/api/submissions", json=payload, headers=AUTH)
            assert created.status_code == 201, created.text
            ids.append(created.json()["id"])
        for submission_id in ids:
            settled = _wait_settled(client, submission_id)
            assert settled["status"] == "succeeded"
            assert settled["error"] is None
        assert settled["result"] == expected

        listed = client.get("/api/submissions", headers=AUTH)
        assert listed.status_code == 200, listed.text
        results = {item["id"]: item["result"] for item in listed.json()}
        assert results == {ids[0]: "ok", ids[1]: expected}
        # Runs never carry results, so they were not affected.
        assert client.get("/api/runs").status_code == 200


def test_result_without_a_json_form_reports_an_error(app: FastAPI) -> None:
    class OpaqueSerializer:
        """Custom serializer whose decoded values JSON cannot represent."""

        name = "opaque"

        def serialize(self, value: object) -> bytes:
            return b"opaque"

        def deserialize(self, payload: bytes) -> object:
            return object()

    service = app.state.service
    with TestClient(app, raise_server_exceptions=False) as client:
        created = client.post(
            "/api/submissions", json={"task_name": "echo", "args": ["x"]}, headers=AUTH
        )
        submission_id = created.json()["id"]
        _wait_settled(client, submission_id)

        service.scheduler.serializers.register(OpaqueSerializer())
        original = service.scheduler.results.get_result

        async def opaque_result(invocation_id: str) -> object:
            record = await original(invocation_id)
            record.format = "opaque"
            return record

        service.scheduler.results.get_result = opaque_result
        body = client.get(f"/api/submissions/{submission_id}", headers=AUTH)
        assert body.status_code == 200, body.text
        assert body.json()["status"] == "succeeded"
        assert body.json()["result"] is None
        assert body.json()["error"] == "result cannot be represented as JSON"
        assert client.get("/api/submissions", headers=AUTH).status_code == 200


def test_submitted_type_tags_are_plain_data(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[object] = []
    monkeypatch.setattr("tests.fixtures.typed_args.on_call", called.append, raising=False)
    body = {"__tf": "enum", "cls": "tests.fixtures.typed_args.on_call", "v": "x"}
    response = client.post(
        "/api/submissions", json={"task_name": "reflect", "args": [body]}, headers=AUTH
    )
    assert response.status_code == 201, response.text
    assert _wait_settled(client, response.json()["id"])["result"] == body
    assert called == []
