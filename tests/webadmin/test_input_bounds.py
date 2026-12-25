"""Out-of-range numbers and dates are 422s, never 500s, on every API input."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

INT32_MAX = 2**31 - 1
INT64_MAX = 2**63 - 1
MAX_DURATION = 250_000_000_000
HUGE = "9" * 30
NOT_FINITE = ["NaN", "Infinity", "-Infinity", "1e400"]

LISTS = ["/api/schedules", "/api/runs", "/api/workflows", "/api/submissions"]


@pytest.fixture
def client(app):
    with TestClient(app, base_url="http://localhost", raise_server_exceptions=False) as test_client:
        yield test_client


def _assert_422(response: Any, field: str) -> None:
    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"]
    assert field in error["hint"]


def _send(client: TestClient, method: str, path: str, body: str) -> Any:
    """Send raw JSON text: NaN, Infinity and 1e400 have no Python JSON form."""
    return client.request(method, path, content=body, headers={"content-type": "application/json"})


def _interval(seconds: str = "3600", *, fixed_rate: bool = True) -> str:
    return f'{{"kind": "interval", "seconds": {seconds}, "fixed_rate": {json.dumps(fixed_rate)}}}'


def _create(client: TestClient, trigger: str, extra: str = "") -> Any:
    body = f'{{"task_name": "record", "args": ["x"], "trigger": {trigger}{extra}}}'
    return _send(client, "POST", "/api/schedules", body)


@pytest.mark.parametrize("path", LISTS)
@pytest.mark.parametrize("value", [str(INT64_MAX + 1), HUGE, "-1", "NaN", "Infinity", "1e400"])
def test_offset_out_of_range(client: TestClient, path: str, value: str) -> None:
    _assert_422(client.get(path, params={"offset": value}), "offset")


@pytest.mark.parametrize("path", LISTS)
def test_largest_offset_is_an_empty_page(client: TestClient, path: str) -> None:
    response = client.get(path, params={"offset": INT64_MAX, "limit": 500})
    assert response.status_code == 200, response.text


@pytest.mark.parametrize("parameter", ["limit", "occurrences"])
@pytest.mark.parametrize("value", ["0", HUGE, "NaN", "Infinity"])
def test_next_runs_parameters_out_of_range(client: TestClient, parameter: str, value: str) -> None:
    _assert_422(client.get("/api/scheduler/next-runs", params={parameter: value}), parameter)


@pytest.mark.parametrize(
    ("field", "values"),
    [
        ("priority", [str(INT32_MAX + 1), str(-INT32_MAX - 2), HUGE, *NOT_FINITE]),
        ("delay", [str(MAX_DURATION + 1), "1e300", HUGE, "-1", *NOT_FINITE]),
    ],
)
def test_submission_numbers_out_of_range(client: TestClient, field: str, values: list[str]) -> None:
    for value in values:
        body = f'{{"task_name": "record", "args": ["x"], "{field}": {value}}}'
        _assert_422(_send(client, "POST", "/api/submissions", body), field)


@pytest.mark.parametrize(
    ("field", "value"),
    [("priority", INT32_MAX), ("priority", -INT32_MAX - 1), ("delay", MAX_DURATION)],
)
def test_submission_limits_are_accepted(client: TestClient, field: str, value: int) -> None:
    payload = {"task_name": "record", "args": ["x"], "delay": 3600, field: value}
    response = client.post("/api/submissions", json=payload)
    assert response.status_code == 201, response.text


@pytest.mark.parametrize("fixed_rate", [True, False])
@pytest.mark.parametrize(
    "seconds", [str(MAX_DURATION + 1), "1e300", HUGE, "0", "-1", "1e-7", "5e-324", *NOT_FINITE]
)
def test_interval_out_of_range(client: TestClient, seconds: str, fixed_rate: bool) -> None:
    trigger = _interval(seconds, fixed_rate=fixed_rate)
    _assert_422(_create(client, trigger), "seconds")
    schedule_id = _create(client, _interval()).json()["id"]
    patched = _send(client, "PATCH", f"/api/schedules/{schedule_id}", f'{{"trigger": {trigger}}}')
    _assert_422(patched, "seconds")


@pytest.mark.parametrize("value", [str(INT32_MAX + 1), HUGE, "0", *NOT_FINITE])
def test_max_runs_out_of_range(client: TestClient, value: str) -> None:
    _assert_422(_create(client, _interval(), f', "max_runs": {value}'), "max_runs")
    schedule_id = _create(client, _interval()).json()["id"]
    patched = _send(client, "PATCH", f"/api/schedules/{schedule_id}", f'{{"max_runs": {value}}}')
    _assert_422(patched, "max_runs")


def test_schedule_limits_are_accepted(client: TestClient) -> None:
    for fixed_rate in (True, False):
        trigger = _interval(str(MAX_DURATION), fixed_rate=fixed_rate)
        created = _create(client, trigger, f', "max_runs": {INT32_MAX}')
        assert created.status_code == 201, created.text
    assert client.get("/api/scheduler/next-runs").status_code == 200
    assert client.get("/api/schedules").status_code == 200


@pytest.mark.parametrize(
    "run_at",
    ["0001-01-01T00:00:00+14:00", "9999-12-31T23:59:59-12:00", *NOT_FINITE],
)
def test_run_at_out_of_range(client: TestClient, run_at: str) -> None:
    value = run_at if run_at in NOT_FINITE else json.dumps(run_at)
    trigger = f'{{"kind": "once", "run_at": {value}}}'
    _assert_422(_create(client, trigger), "run_at")
    schedule_id = _create(client, _interval()).json()["id"]
    patched = _send(client, "PATCH", f"/api/schedules/{schedule_id}", f'{{"trigger": {trigger}}}')
    _assert_422(patched, "run_at")


@pytest.mark.parametrize("fixed_rate", [True, False])
def test_interval_after_a_far_future_fire_is_rejected(client: TestClient, fixed_rate: bool) -> None:
    """Both values are in range, but the next fire would be past year 9999."""
    created = _create(client, _interval())
    assert created.status_code == 201, created.text
    schedule_id = created.json()["id"]
    persistence = client.app.state.service.scheduler.persistence

    async def start_far_ahead() -> None:
        record = await persistence.get_schedule(schedule_id)
        record.start_at = datetime(9999, 1, 1, tzinfo=UTC)
        await persistence.save_schedule(record)

    client.portal.call(start_far_ahead)
    path = f"/api/schedules/{schedule_id}"
    trigger = _interval(str(MAX_DURATION), fixed_rate=fixed_rate)
    response = _send(client, "PATCH", path, f'{{"trigger": {trigger}}}')
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "invalid_trigger"
    assert client.get(path).json()["trigger"]["seconds"] == 3600


@pytest.mark.parametrize("fixed_rate", [True, False])
def test_interval_replaces_a_far_future_one_off(client: TestClient, fixed_rate: bool) -> None:
    """The interval counts from now, not from the run it replaces."""
    created = _create(client, '{"kind": "once", "run_at": "9999-12-31T00:00:00Z"}')
    path = f"/api/schedules/{created.json()['id']}"
    trigger = _interval(str(MAX_DURATION), fixed_rate=fixed_rate)
    response = _send(client, "PATCH", path, f'{{"trigger": {trigger}}}')
    assert response.status_code == 200, response.text
    assert response.json()["next_fire_at"] < "9999"


@pytest.mark.parametrize("timezone", ["Europe", "a" * 5000, "Not/AZone"])
def test_unusable_timezone(client: TestClient, timezone: str) -> None:
    trigger = json.dumps({"kind": "cron", "expr": "* * * * *", "timezone": timezone})
    response = _create(client, trigger)
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "invalid_trigger"


def test_bounds_are_in_the_openapi_schema(client: TestClient) -> None:
    document = client.get("/api/openapi.json").json()
    for path in LISTS:
        parameters = document["paths"][path]["get"]["parameters"]
        offset = next(item["schema"] for item in parameters if item["name"] == "offset")
        assert (offset["minimum"], offset["maximum"]) == (0, INT64_MAX), path

    schemas = document["components"]["schemas"]

    def bounds(model: str, field: str) -> dict[str, Any]:
        schema = schemas[model]["properties"][field]
        return next((item for item in schema.get("anyOf", []) if "maximum" in item), schema)

    assert bounds("SubmissionCreate", "priority")["minimum"] == -INT32_MAX - 1
    assert bounds("SubmissionCreate", "priority")["maximum"] == INT32_MAX
    assert bounds("SubmissionCreate", "delay")["maximum"] == MAX_DURATION
    assert bounds("ScheduleCreate", "max_runs")["maximum"] == INT32_MAX
    assert bounds("SchedulePatch", "max_runs")["maximum"] == INT32_MAX
    assert bounds("IntervalTriggerIn", "seconds")["minimum"] == 0.000001
    assert bounds("IntervalTriggerIn", "seconds")["maximum"] == MAX_DURATION
