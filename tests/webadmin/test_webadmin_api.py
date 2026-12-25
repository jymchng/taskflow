"""API behaviour tests for the taskflow web console backend."""

from __future__ import annotations

import gzip
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings


def _create_interval(
    client: TestClient,
    *,
    task_name: str = "record",
    seconds: float = 3600,
    args: list[object] | None = None,
) -> str:
    response = client.post(
        "/api/schedules",
        json={
            "task_name": task_name,
            "trigger": {"kind": "interval", "seconds": seconds},
            "args": args or [],
        },
    )
    assert response.status_code == 201, response.text
    schedule_id: str = response.json()["id"]
    return schedule_id


def test_health(client: TestClient, settings: Settings) -> None:
    response = client.get("/api/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["scheduler_running"] is True
    assert body["database"] == str(settings.database)
    assert body["version"]


def test_lists_registered_tasks(client: TestClient) -> None:
    response = client.get("/api/tasks")
    assert response.status_code == 200
    body = response.json()
    by_name = {item["name"]: item for item in body}
    assert set(by_name) == {"record", "explode"}
    assert by_name["record"]["queue"] == "default"
    assert by_name["record"]["description"]


def test_schedule_crud(client: TestClient) -> None:
    created = client.post(
        "/api/schedules",
        json={
            "task_name": "record",
            "trigger": {"kind": "cron", "expr": "*/5 * * * *", "timezone": "UTC"},
        },
    )
    assert created.status_code == 201, created.text
    body = created.json()
    schedule_id = body["id"]
    assert schedule_id.startswith("sch_")
    assert body["task_name"] == "record"
    assert body["trigger"] == {"kind": "cron", "expr": "*/5 * * * *", "timezone": "UTC"}
    assert body["enabled"] is True
    assert body["status"] == "active"
    assert body["next_fire_at"] is not None
    assert body["created_at"] is not None
    assert body["stats"] == {"run_count": 0, "last_fire_at": None}

    listed = client.get("/api/schedules")
    assert listed.status_code == 200
    page = listed.json()
    assert [item["id"] for item in page["data"]] == [schedule_id]
    assert page["meta"] == {"limit": 50, "offset": 0, "total": 1}

    fetched = client.get(f"/api/schedules/{schedule_id}")
    assert fetched.status_code == 200
    assert fetched.json()["id"] == schedule_id

    patched = client.patch(
        f"/api/schedules/{schedule_id}",
        json={
            "trigger": {"kind": "interval", "seconds": 120},
            "description": "every two minutes",
            "queue": "batch",
        },
    )
    assert patched.status_code == 200, patched.text
    patched_body = patched.json()
    assert patched_body["trigger"]["kind"] == "interval"
    assert patched_body["trigger"]["seconds"] == 120
    assert patched_body["description"] == "every two minutes"
    assert patched_body["queue"] == "batch"

    deleted = client.delete(f"/api/schedules/{schedule_id}")
    assert deleted.status_code == 204
    assert client.get(f"/api/schedules/{schedule_id}").status_code == 404


def test_once_trigger(client: TestClient, tmp_path: Path) -> None:
    run_at = datetime.now(UTC) + timedelta(hours=1)
    response = client.post(
        "/api/schedules",
        json={
            "task_name": "record",
            "trigger": {"kind": "once", "run_at": run_at.isoformat()},
            "args": [str(tmp_path / "calls.log")],
        },
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["trigger"]["kind"] == "once"
    assert body["next_fire_at"] is not None


def test_pause_resume_and_enabled_patch(client: TestClient) -> None:
    schedule_id = _create_interval(client)

    paused = client.post(f"/api/schedules/{schedule_id}/pause")
    assert paused.status_code == 200
    assert paused.json()["enabled"] is False
    assert paused.json()["status"] == "paused"
    # Pausing twice is idempotent.
    assert client.post(f"/api/schedules/{schedule_id}/pause").status_code == 200

    resumed = client.post(f"/api/schedules/{schedule_id}/resume")
    assert resumed.status_code == 200
    assert resumed.json()["enabled"] is True
    assert resumed.json()["status"] == "active"

    disabled = client.patch(f"/api/schedules/{schedule_id}", json={"enabled": False})
    assert disabled.status_code == 200
    assert disabled.json()["enabled"] is False
    enabled = client.patch(f"/api/schedules/{schedule_id}", json={"enabled": True})
    assert enabled.status_code == 200
    assert enabled.json()["enabled"] is True


def test_validation_errors(client: TestClient) -> None:
    cases: list[tuple[dict[str, object], str]] = [
        ({"task_name": "nope", "trigger": {"kind": "interval", "seconds": 60}}, "unknown_task"),
        (
            {"task_name": "record", "trigger": {"kind": "interval", "seconds": 0}},
            "validation_error",
        ),
        ({"task_name": "record", "trigger": {"kind": "cron", "expr": ""}}, "validation_error"),
        (
            {"task_name": "record", "trigger": {"kind": "once", "run_at": "not-a-date"}},
            "validation_error",
        ),
        ({"task_name": "record"}, "validation_error"),
        (
            {"task_name": "record", "trigger": {"kind": "interval", "seconds": 60}, "bogus": 1},
            "validation_error",
        ),
        (
            {"task_name": "record", "trigger": {"kind": "cron", "expr": "not a cron"}},
            "invalid_trigger",
        ),
    ]
    for payload, code in cases:
        response = client.post("/api/schedules", json=payload)
        assert response.status_code == 422, (payload, response.text)
        assert response.json()["error"]["code"] == code, (payload, response.json())


def test_run_now_executes_task(
    client: TestClient, tmp_path: Path, wait_for: Callable[..., None]
) -> None:
    log = tmp_path / "calls.log"
    schedule_id = _create_interval(client, args=[str(log), "run-now"])

    response = client.post(f"/api/schedules/{schedule_id}/run-now")
    assert response.status_code == 202, response.text
    run = response.json()
    assert run["schedule_id"] == schedule_id
    assert run["task_name"] == "record"

    def completed() -> bool:
        detail = client.get(f"/api/runs/{run['id']}")
        return detail.status_code == 200 and detail.json()["status"] == "succeeded"

    wait_for(completed, message="manual run to succeed")
    assert "run-now" in log.read_text(encoding="utf-8")


def test_failed_run_records_error(client: TestClient, wait_for: Callable[..., None]) -> None:
    schedule_id = _create_interval(client, task_name="explode")
    run = client.post(f"/api/schedules/{schedule_id}/run-now").json()

    def failed() -> bool:
        detail = client.get(f"/api/runs/{run['id']}")
        return detail.status_code == 200 and detail.json()["status"] == "failed"

    wait_for(failed, message="manual run to fail")
    detail = client.get(f"/api/runs/{run['id']}").json()
    assert detail["error"]
    assert "boom" in detail["error"]


def test_runs_listing_and_filters(
    client: TestClient, tmp_path: Path, wait_for: Callable[..., None]
) -> None:
    schedule_id = _create_interval(client, args=[str(tmp_path / "calls.log")])
    run_id = client.post(f"/api/schedules/{schedule_id}/run-now").json()["id"]

    def completed() -> bool:
        detail = client.get(f"/api/runs/{run_id}")
        return detail.status_code == 200 and detail.json()["status"] == "succeeded"

    wait_for(completed, message="run to succeed")

    listing = client.get(
        "/api/runs",
        params={"schedule_id": schedule_id, "status": "succeeded", "limit": 5},
    )
    assert listing.status_code == 200
    page = listing.json()
    items = page["data"]
    assert any(item["id"] == run_id for item in items)
    assert all(item["schedule_id"] == schedule_id for item in items)
    assert page["meta"]["limit"] == 5
    assert page["meta"]["total"] == len(items)

    invalid = client.get("/api/runs", params={"status": "bogus"})
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "invalid_status"

    empty = client.get("/api/runs", params={"schedule_id": "sch_missing"})
    assert empty.status_code == 200
    assert empty.json() == {
        "data": [],
        "meta": {"limit": 50, "offset": 0, "total": 0},
    }


def test_worker_pool_metrics(
    client: TestClient, tmp_path: Path, wait_for: Callable[..., None]
) -> None:
    response = client.get("/api/workers")
    assert response.status_code == 200
    pools = response.json()
    assert len(pools) == 1
    pool = pools[0]
    assert pool["concurrency"] == 10
    assert pool["active"] == 0
    assert pool["adaptive"]["enabled"] is False
    assert pool["adaptive"]["min_concurrency"] == 1
    assert pool["adaptive"]["max_concurrency"] == 64
    assert pool["queue_depth"] >= 0

    schedule_id = _create_interval(client, args=[str(tmp_path / "calls.log")])
    client.post(f"/api/schedules/{schedule_id}/run-now").json()["id"]

    def executed() -> bool:
        return client.get("/api/workers").json()[0]["executed"] >= 1

    wait_for(executed, message="worker to report the execution")

    updated = client.get("/api/workers").json()[0]
    assert updated["claimed"] >= 1
    assert updated["failed"] == 0
    assert updated["p95_latency_ms"] is not None


def test_stats(client: TestClient, tmp_path: Path, wait_for: Callable[..., None]) -> None:
    schedule_id = _create_interval(client, args=[str(tmp_path / "calls.log")])
    run_id = client.post(f"/api/schedules/{schedule_id}/run-now").json()["id"]

    def completed() -> bool:
        detail = client.get(f"/api/runs/{run_id}")
        return detail.status_code == 200 and detail.json()["status"] == "succeeded"

    wait_for(completed, message="run to succeed")

    response = client.get("/api/stats")
    assert response.status_code == 200
    stats = response.json()
    assert stats["schedules"]["total"] == 1
    assert stats["schedules"]["by_status"]["active"] == 1
    assert stats["runs"]["total"] >= 1
    assert stats["runs"]["by_status"]["succeeded"] >= 1
    assert stats["upcoming"][0]["schedule_id"] == schedule_id


def test_not_found_errors(client: TestClient) -> None:
    missing = "sch_missing"
    requests: list[tuple[str, str, dict[str, object] | None]] = [
        ("GET", f"/api/schedules/{missing}", None),
        ("PATCH", f"/api/schedules/{missing}", {"enabled": False}),
        ("DELETE", f"/api/schedules/{missing}", None),
        ("POST", f"/api/schedules/{missing}/pause", None),
        ("POST", f"/api/schedules/{missing}/resume", None),
        ("POST", f"/api/schedules/{missing}/run-now", None),
    ]
    for method, path, payload in requests:
        response = client.request(method, path, json=payload)
        assert response.status_code == 404, (method, path, response.text)
        assert response.json()["error"]["code"] == "schedule_not_found", (method, path)

    run = client.get("/api/runs/inv_missing")
    assert run.status_code == 404
    assert run.json()["error"]["code"] == "run_not_found"

    unknown = client.get("/api/does-not-exist")
    assert unknown.status_code == 404
    assert unknown.json()["error"]["code"] == "not_found"


# --------------------------------------------------------------------------- #
# Scheduler introspection (counters, timing, next-runs preview, knobs)
# --------------------------------------------------------------------------- #
def test_scheduler_info_reports_counters_and_knobs(
    client: TestClient,
    settings: Settings,
    wait_for: Callable[..., None],
) -> None:
    wait_for(
        lambda: (client.get("/api/scheduler").json().get("counters") or {}).get("ticks", 0) >= 1,
        message="engine tick",
    )
    response = client.get("/api/scheduler")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["running"] is True
    assert body["tick_interval"] == settings.tick_interval
    assert body["dispatch_batch_size"] == settings.dispatch_batch_size
    assert body["counters"]["ticks"] >= 1
    assert isinstance(body["counters"]["skipped_by_reason"], dict)
    assert body["tick_timing"]["avg_ms"] >= 0.0
    assert body["tick_timing"]["max_ms"] >= body["tick_timing"]["last_ms"] >= 0.0
    assert body["last_tick"]["duration_ms"] >= 0.0


def test_next_runs_previews_each_schedule(client: TestClient) -> None:
    first = _create_interval(client, seconds=300)
    second = _create_interval(client, seconds=600)

    response = client.get("/api/scheduler/next-runs", params={"occurrences": 3})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["occurrences"] == 3
    assert body["generated_at"]
    by_id = {item["schedule_id"]: item for item in body["schedules"]}
    assert {first, second} <= set(by_id)
    for schedule_id in (first, second):
        entry = by_id[schedule_id]
        assert entry["status"] == "active"
        assert len(entry["upcoming"]) == 3
        assert entry["upcoming"] == sorted(entry["upcoming"])
        assert entry["next_fire_at"] is not None


def test_next_runs_query_validation(client: TestClient) -> None:
    assert client.get("/api/scheduler/next-runs", params={"occurrences": 0}).status_code == 422
    assert client.get("/api/scheduler/next-runs", params={"limit": 0}).status_code == 422


def test_scheduler_endpoints_without_running_engine(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data", scheduler_enabled=False)
    app = create_app(settings)
    with TestClient(app, base_url="http://localhost") as client:
        info = client.get("/api/scheduler")
        assert info.status_code == 200
        assert info.json()["running"] is False
        assert info.json()["counters"] is None
        assert info.json()["last_tick"] is None

        preview = client.get("/api/scheduler/next-runs")
        assert preview.status_code == 409
        assert preview.json()["error"]["code"] == "scheduler_not_running"


def test_settings_reject_invalid_engine_knobs(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        Settings(data_dir=tmp_path, tick_interval=0)
    with pytest.raises(ValueError):
        Settings(data_dir=tmp_path, dispatch_batch_size=0)


def test_settings_read_engine_knobs_from_env(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("TASKFLOW_WEBADMIN_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("TASKFLOW_WEBADMIN_TICK_INTERVAL", "0.5")
    monkeypatch.setenv("TASKFLOW_WEBADMIN_DISPATCH_BATCH_SIZE", "7")
    settings = Settings.from_env()
    assert settings.tick_interval == 0.5
    assert settings.dispatch_batch_size == 7


# --------------------------------------------------------------------------- #
# Transport: gzip compression
# --------------------------------------------------------------------------- #
def test_large_json_responses_are_gzipped_when_requested(client: TestClient) -> None:
    plain = client.get("/api/openapi.json", headers={"accept-encoding": "identity"})
    assert plain.status_code == 200
    assert "content-encoding" not in plain.headers

    # Read the raw wire bytes: httpx transparently decodes gzip on .content.
    with client.stream(
        "GET", "/api/openapi.json", headers={"accept-encoding": "gzip"}
    ) as compressed:
        assert compressed.status_code == 200
        assert compressed.headers["content-encoding"] == "gzip"
        assert compressed.headers["vary"] == "Accept-Encoding"
        raw = b"".join(compressed.iter_raw())

    assert len(raw) < len(plain.content)
    assert gzip.decompress(raw) == plain.content


def test_small_responses_are_not_gzipped(client: TestClient) -> None:
    response = client.get("/api/health", headers={"accept-encoding": "gzip"})
    assert response.status_code == 200
    assert "content-encoding" not in response.headers
