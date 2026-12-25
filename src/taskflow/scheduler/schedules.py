"""Schedule entities: declarative specs and the caller-side ``Schedule`` facade."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from taskflow._utils import to_utc
from taskflow.core.states import ScheduleStatus
from taskflow.exceptions import ConfigurationError

if TYPE_CHECKING:
    from taskflow.scheduler.scheduler import Scheduler

__all__ = ["Schedule", "ScheduleSpec"]


@dataclass(slots=True)
class ScheduleSpec:
    """Declarative schedule configuration (attached by ``@schedule()`` or
    passed to ``schedule_interval``/``schedule_cron``/``schedule_calendar``).
    """

    trigger: dict[str, Any]
    timezone: str | None = None
    queue: str | None = None
    priority: int = 0
    misfire_policy: str = "fire_once"
    max_runs: int | None = None
    start_at: datetime | None = None
    end_at: datetime | None = None
    correlation_id: str | None = None
    tenant: str | None = None
    overlap_policy: str = "allow"
    tags: tuple[str, ...] = ()
    description: str | None = None
    options: dict[str, Any] = field(default_factory=dict)
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    key: str | None = None  # identity of a @schedule() declaration on its task
    #: The trigger as 0.3.0 stored it for the same declaration, if that differs.
    trigger_of_0_3: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.trigger.get("type") == "event" and self.overlap_policy == "queue":
            raise ConfigurationError(
                "overlap_policy='queue' needs a due time, which an event does not have; "
                "use 'allow', 'forbid', 'coalesce' or 'replace' with on_event"
            )


class Schedule:
    """Handle to a persisted schedule entity.

    Obtained from ``scheduler.schedule_interval(...)`` / ``schedule_cron`` /
    ``schedule_calendar`` / ``get_schedule``. Supports the full management
    API: pause, resume, cancel (complete now), delete, and reschedule.
    """

    def __init__(self, scheduler: Scheduler, record: Any) -> None:
        self._scheduler = scheduler
        self._record = record

    # -- inspected state ----------------------------------------------------
    @property
    def id(self) -> str:
        return self._record.id

    @property
    def task_name(self) -> str:
        return self._record.task_name

    @property
    def status(self) -> ScheduleStatus:
        return self._record.status

    @property
    def next_run_at(self) -> datetime | None:
        return self._record.next_run_at

    @property
    def last_run_at(self) -> datetime | None:
        return self._record.last_run_at

    @property
    def run_count(self) -> int:
        return self._record.run_count

    @property
    def timezone(self) -> str:
        return self._record.timezone

    @property
    def trigger_spec(self) -> dict[str, Any]:
        return dict(self._record.trigger)

    def __repr__(self) -> str:
        return (
            f"Schedule(id={self.id!r}, task={self.task_name!r}, status={self.status.value!r}, "
            f"next_run={self.next_run_at.isoformat() if self.next_run_at else None})"
        )

    # -- management -----------------------------------------------------------
    async def refresh(self) -> Schedule:
        record = await self._scheduler.get_schedule_record(self.id)
        if record is None:
            from taskflow.exceptions import ScheduleNotFoundError

            raise ScheduleNotFoundError(f"schedule {self.id} no longer exists")
        self._record = record
        return self

    async def pause(self) -> None:
        await self._scheduler.pause_schedule(self.id)

    async def resume(self) -> None:
        await self._scheduler.resume_schedule(self.id)

    async def cancel(self) -> None:
        """Stop the schedule permanently (status ``completed``)."""
        await self._scheduler.cancel_schedule(self.id)

    async def delete(self) -> None:
        await self._scheduler.delete_schedule(self.id)

    async def reschedule(
        self,
        *,
        trigger: dict[str, Any] | None = None,
        timezone: str | None = None,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        max_runs: int | None = None,
        misfire_policy: str | None = None,
        queue: str | None = None,
        priority: int | None = None,
    ) -> None:
        """Update configuration; new timing moves ``next_run_at`` immediately."""
        await self._scheduler.reschedule_schedule(
            self.id,
            trigger=trigger,
            timezone=timezone,
            start_at=start_at,
            end_at=end_at,
            max_runs=max_runs,
            misfire_policy=misfire_policy,
            queue=queue,
            priority=priority,
        )

    async def next_run_preview(self, *, after: datetime | None = None) -> datetime | None:
        """Compute (without persisting) the next fire after *after*."""
        from taskflow.scheduler.triggers import build_trigger

        trigger = build_trigger(self._record.trigger, default_timezone=self._record.timezone)
        moment = to_utc(after) if after is not None else datetime.now(tz=UTC)
        return trigger.next_fire_time(
            after=moment,
            anchor=self._record.start_at or self._record.created_at or moment,
            last_fire=self._record.last_run_at,
        )
