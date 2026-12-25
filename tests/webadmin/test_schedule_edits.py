"""Editing a schedule over the API is one change: no pause or run gets lost (#387)."""

from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskflow.core.states import ScheduleStatus

HOURLY = {"kind": "interval", "seconds": 3600}
DAILY = {"kind": "interval", "seconds": 86400}
DAY = timedelta(days=1)


def _create(client: TestClient) -> str:
    body = {"task_name": "record", "args": ["x"], "trigger": HOURLY}
    response = client.post("/api/schedules", json=body)
    assert response.status_code == 201, response.text
    return response.json()["id"]


def _persistence(client: TestClient) -> Any:
    return client.app.state.service.scheduler.persistence


def _patch(client: TestClient, schedule_id: str, **changes: Any) -> dict[str, Any]:
    response = client.patch(f"/api/schedules/{schedule_id}", json=changes)
    assert response.status_code == 200, response.text
    return response.json()


def _watch_status(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> list[ScheduleStatus]:
    """The stored status after every write."""
    persistence, seen = _persistence(client), []

    def watched(write: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
        async def _write(target: Any, *args: Any, **kwargs: Any) -> Any:
            result = await write(target, *args, **kwargs)
            stored = await persistence.get_schedule(getattr(target, "id", target))
            seen.append(stored.status)
            return result

        return _write

    for name in ("save_schedule", "compare_and_save_schedule", "update_schedule_status"):
        monkeypatch.setattr(persistence, name, watched(getattr(persistence, name)))
    return seen


def _interrupt(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, meanwhile: Callable[[], Awaitable[Any]]
) -> list[Any]:
    """Run *meanwhile* once, right after the edit read the record it changes."""
    persistence = _persistence(client)
    read, reads, pending = persistence.get_schedule, [], [meanwhile]

    async def interrupted(schedule_id: str) -> Any:
        record = await read(schedule_id)
        reads.append(schedule_id)
        if len(reads) == 2:  # the first read only checks that it exists
            await pending.pop()()
        return record

    monkeypatch.setattr(persistence, "get_schedule", interrupted)
    return pending


def test_paused_schedule_is_never_active_during_an_edit(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    schedule_id = _create(client)
    client.post(f"/api/schedules/{schedule_id}/pause")
    seen = _watch_status(client, monkeypatch)
    edited = _patch(client, schedule_id, trigger=DAILY, description="daily", max_runs=3)
    assert seen == [ScheduleStatus.PAUSED]
    assert (edited["status"], edited["description"]) == ("paused", "daily")
    assert edited["trigger"]["seconds"] == 86400


def test_pausing_edit_never_runs_the_new_trigger(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    schedule_id = _create(client)
    seen = _watch_status(client, monkeypatch)
    assert _patch(client, schedule_id, trigger=DAILY, enabled=False)["status"] == "paused"
    assert set(seen) == {ScheduleStatus.PAUSED}


def test_resuming_edit_starts_with_the_new_trigger(client: TestClient) -> None:
    schedule_id = _create(client)
    client.post(f"/api/schedules/{schedule_id}/pause")
    edited = _patch(client, schedule_id, trigger=DAILY, enabled=True)
    assert (edited["status"], edited["trigger"]["seconds"]) == ("active", 86400)


@pytest.mark.parametrize("changes", [{"trigger": DAILY}, {"description": "new"}])
def test_edit_keeps_a_concurrent_pause(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, changes: dict[str, Any]
) -> None:
    schedule_id = _create(client)
    persistence = _persistence(client)
    pending = _interrupt(
        client,
        monkeypatch,
        lambda: persistence.update_schedule_status(schedule_id, ScheduleStatus.PAUSED),
    )
    assert _patch(client, schedule_id, **changes)["status"] == "paused"
    assert not pending


def test_edit_does_not_move_a_schedule_back_to_a_past_run(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    schedule_id = _create(client)
    persistence = _persistence(client)
    created = dataclasses.replace(client.portal.call(persistence.get_schedule, schedule_id))
    advanced = created.next_run_at + DAY

    async def fire() -> None:
        await persistence.save_schedule(
            dataclasses.replace(created, next_run_at=advanced, run_count=1)
        )

    pending = _interrupt(client, monkeypatch, fire)
    _patch(client, schedule_id, description="new")
    assert not pending
    stored = client.portal.call(persistence.get_schedule, schedule_id)
    assert (stored.run_count, stored.description) == (1, "new")
    assert abs(stored.next_run_at - advanced) < timedelta(milliseconds=1)


def test_max_runs_is_cleared_with_and_without_a_trigger(client: TestClient) -> None:
    schedule_id = _create(client)

    def max_runs() -> Any:
        return client.portal.call(_persistence(client).get_schedule, schedule_id).max_runs

    for changes in ({}, {"trigger": DAILY}):
        _patch(client, schedule_id, max_runs=5)
        assert max_runs() == 5
        _patch(client, schedule_id, max_runs=None, **changes)
        assert max_runs() is None
