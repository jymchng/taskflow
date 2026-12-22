"""Default templates and the generic fallback."""

from __future__ import annotations

import pytest

from taskflow.notifications import DEFAULT_TEMPLATES, NotificationTemplate, render_notification


@pytest.mark.parametrize(
    ("event", "fields", "expected"),
    [
        (
            "TaskFailed",
            {
                "task_name": "send_email",
                "attempts": 3,
                "invocation_id": "inv-1",
                "exc_type": "ValueError",
                "error": "bad address",
                "worker_id": "w-1",
            },
            "Task failed: send_email",
        ),
        (
            "TaskRetried",
            {"task_name": "send_email", "attempt": 2, "delay": 1.5, "invocation_id": "inv-1", "error": "boom"},
            "Task retrying: send_email",
        ),
        (
            "TaskDeadLettered",
            {"task_name": "send_email", "attempts": 5, "invocation_id": "inv-1", "error": "boom"},
            "Task dead-lettered: send_email",
        ),
        (
            "WorkflowFailed",
            {"workflow_name": "etl", "workflow_id": "wf-1", "step_name": "load", "error": "boom"},
            "Workflow failed: etl",
        ),
        ("WorkerStopped", {"worker_id": "w-9"}, "Worker stopped: w-9"),
        (
            "ScheduleMisfired",
            {"schedule_id": "sch-1", "misfired": 4, "policy": "fire_once"},
            "Schedule misfire: sch-1",
        ),
    ],
)
def test_default_templates_render(event: str, fields: dict, expected: str) -> None:
    notification = render_notification(event, fields)
    assert notification.event == event
    assert notification.title == expected
    assert notification.severity == DEFAULT_TEMPLATES[event].severity


def test_failed_template_includes_error_details() -> None:
    notification = render_notification(
        "TaskFailed",
        {
            "task_name": "t",
            "attempts": 2,
            "invocation_id": "i",
            "exc_type": "TimeoutError",
            "error": "too slow",
            "worker_id": "w",
        },
    )
    assert "TimeoutError: too slow" in notification.body
    assert "invocation: i" in notification.body


def test_unknown_event_uses_generic_fallback() -> None:
    notification = render_notification(
        "SomethingHappened", {"task_name": "t", "attempt": 2}
    )
    assert notification.title == "SomethingHappened"
    assert "task_name: t" in notification.body
    assert "attempt: 2" in notification.body
    assert notification.severity == "info"


def test_missing_fields_render_as_dash() -> None:
    notification = render_notification("TaskFailed", {"task_name": "t"})
    assert notification.title == "Task failed: t"
    assert "invocation: -" in notification.body


def test_custom_template_mapping_can_override_fallback() -> None:
    notification = render_notification(
        "TaskFailed",
        {"task_name": "t"},
        templates={"default": NotificationTemplate("custom {event}", "body")},
    )
    assert notification.title == "custom TaskFailed"
    assert notification.body == "body"


def test_dedup_key_is_carried_through_rendering() -> None:
    notification = render_notification("WorkerStopped", {"worker_id": "w"}, dedup_key="k")
    assert notification.dedup_key == "k"
