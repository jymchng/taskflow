"""Default notification templates.

Templates are plain :class:`str` format strings rendered with the event name
and the event's dataclass fields. Missing fields render as ``-`` instead of
raising, so a template never becomes a delivery failure.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from taskflow.notifications.protocols import Notification

__all__ = [
    "DEFAULT_TEMPLATES",
    "NotificationTemplate",
    "render_notification",
]


class _SafeValues(dict[str, Any]):
    """Format mapping that renders unknown placeholders as ``-``."""

    def __missing__(self, key: str) -> str:
        return "-"


def _details(fields: Mapping[str, Any]) -> str:
    if not fields:
        return "-"
    return "\n".join(f"{key}: {value}" for key, value in sorted(fields.items()))


@dataclass(frozen=True, slots=True)
class NotificationTemplate:
    """A title/body pair plus the severity assigned to the notification."""

    title: str
    body: str
    severity: str = "info"

    def render(
        self,
        event: str,
        fields: Mapping[str, Any] | None = None,
        *,
        dedup_key: str | None = None,
    ) -> Notification:
        values = _SafeValues({"event": event, "details": _details(fields or {})})
        values.update(fields or {})
        return Notification(
            title=self.title.format_map(values),
            body=self.body.format_map(values),
            event=event,
            severity=self.severity,
            fields=dict(fields or {}),
            dedup_key=dedup_key,
        )


DEFAULT_TEMPLATES: dict[str, NotificationTemplate] = {
    "TaskFailed": NotificationTemplate(
        title="Task failed: {task_name}",
        body=(
            "Task {task_name} failed after {attempts} attempt(s).\n"
            "invocation: {invocation_id}\n"
            "error: {exc_type}: {error}\n"
            "worker: {worker_id}"
        ),
        severity="error",
    ),
    "TaskRetried": NotificationTemplate(
        title="Task retrying: {task_name}",
        body=(
            "Task {task_name} will retry (attempt {attempt}) in {delay}s.\n"
            "invocation: {invocation_id}\n"
            "error: {error}"
        ),
        severity="warning",
    ),
    "TaskDeadLettered": NotificationTemplate(
        title="Task dead-lettered: {task_name}",
        body=(
            "Task {task_name} was dead-lettered after {attempts} attempt(s).\n"
            "invocation: {invocation_id}\n"
            "error: {error}"
        ),
        severity="critical",
    ),
    "WorkflowFailed": NotificationTemplate(
        title="Workflow failed: {workflow_name}",
        body=(
            "Workflow {workflow_name} failed.\n"
            "workflow: {workflow_id}\n"
            "step: {step_name}\n"
            "error: {error}"
        ),
        severity="critical",
    ),
    "WorkerStopped": NotificationTemplate(
        title="Worker stopped: {worker_id}",
        body=(
            "Worker {worker_id} stopped.\n"
            "If this was unexpected, check the worker logs and the queue backlog."
        ),
        severity="warning",
    ),
    "ScheduleMisfired": NotificationTemplate(
        title="Schedule misfire: {schedule_id}",
        body=(
            "Schedule {schedule_id} missed its run window.\n"
            "misfired runs: {misfired}\n"
            "policy: {policy}"
        ),
        severity="warning",
    ),
    "default": NotificationTemplate(
        title="{event}",
        body="{event}\n{details}",
        severity="info",
    ),
}


def render_notification(
    event: str,
    fields: Mapping[str, Any] | None = None,
    *,
    templates: Mapping[str, NotificationTemplate] | None = None,
    dedup_key: str | None = None,
) -> Notification:
    """Render *event* with the matching template, or the generic fallback."""
    registry = templates if templates is not None else DEFAULT_TEMPLATES
    template = registry.get(event) or registry.get("default") or DEFAULT_TEMPLATES["default"]
    return template.render(event, fields, dedup_key=dedup_key)
