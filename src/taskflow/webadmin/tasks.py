"""Built-in demo tasks so the standalone console has something to schedule.

Applications embedding the console pass their own tasks to ``create_app``;
when none are supplied these are registered instead.
"""

from __future__ import annotations

from taskflow import task

__all__ = ["DEMO_TASKS", "ping"]


@task(name="ping", description="Health-check task that returns 'pong'.")
async def ping() -> str:
    """Return ``pong`` (useful for smoke-testing schedules end to end)."""
    return "pong"


DEMO_TASKS = (ping,)
