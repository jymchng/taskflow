"""The web console lists records whose arguments it cannot reconstruct."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from tests.fixtures import typed_args

from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import TaskState
from taskflow.persistence.models import ScheduleRecord


def test_console_shows_unreadable_records_with_a_note(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    persistence = client.app.state.service.scheduler.persistence
    now = datetime.now(tz=UTC)
    args = (typed_args.Color.RED,)
    for run_id, run_args in (("bad", args), ("good", (1,))):
        client.portal.call(
            persistence.save_invocation,
            TaskInvocation(
                id=run_id, task_name="record", args=run_args, status=TaskState.SUCCEEDED,
                created_at=now, tags=("webadmin-submission", "submission", "remote"),
            ),
        )
    client.portal.call(
        persistence.save_schedule,
        ScheduleRecord(
            id="sched", task_name="record", args=args, trigger={"type": "interval", "every": 9999},
            next_run_at=datetime(2999, 1, 1, tzinfo=UTC),
        ),
    )
    monkeypatch.delattr(typed_args, "Color")

    runs = client.get("/api/runs").json()["data"]
    notes = {run["id"]: run["arguments_error"] for run in runs}
    assert notes["good"] is None
    assert "tests.fixtures.typed_args.Color" in notes["bad"]
    assert client.get("/api/runs/bad").json()["arguments_error"] == notes["bad"]
    schedules = client.get("/api/schedules").json()["data"]
    assert [item["arguments_error"] for item in schedules] == [notes["bad"]]
    assert client.get("/api/schedules/sched").json()["arguments_error"] == notes["bad"]
    assert client.get("/api/stats").status_code == 200
