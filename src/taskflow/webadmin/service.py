"""Service layer: a real taskflow Scheduler behind the web console API.

The service owns (unless one is injected) a :class:`~taskflow.scheduler.scheduler.Scheduler`
whose queue, persistence, results and coordination all live in one SQLite
database inside a configurable data directory. Schedules created through the
API are ordinary persisted schedules, so the engine fires them and every fire
is recorded as a task invocation (the console's "run").
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Sequence
from typing import Any

from taskflow import __version__
from taskflow._utils import new_id
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.config.settings import SchedulerConfig
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import Headers, TaskMessage
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.persistence.models import AuditRecord, ScheduleRecord
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.scheduler import Scheduler
from taskflow.webadmin.errors import ApiError
from taskflow.webadmin.schemas import (
    CronTriggerIn,
    HealthInfo,
    IntervalTriggerIn,
    OnceTriggerIn,
    PageMeta,
    RunCounters,
    RunInfo,
    RunPage,
    ScheduleCounters,
    ScheduleCreate,
    ScheduleInfo,
    SchedulePage,
    SchedulePatch,
    ScheduleStats,
    StatsInfo,
    TaskInfo,
    TriggerIn,
    UpcomingRun,
)
from taskflow.webadmin.settings import Settings
from taskflow.webadmin.tasks import DEMO_TASKS

__all__ = ["WebAdminService"]

logger = logging.getLogger("taskflow.webadmin")


class WebAdminService:
    """High-level operations behind the HTTP routes."""

    def __init__(
        self,
        settings: Settings,
        *,
        scheduler: Scheduler | None = None,
        tasks: Sequence[Any] = (),
    ) -> None:
        self.settings = settings
        self.scheduler = scheduler if scheduler is not None else self._build_scheduler()
        self._running = False
        if tasks:
            for target in tasks:
                self.scheduler.register(target)
        elif scheduler is None:
            # Make the standalone console usable out of the box.
            for target in DEMO_TASKS:
                self.scheduler.register(target)

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    def _build_scheduler(self) -> Scheduler:
        self.settings.ensure_directories()
        path = self.settings.database
        return Scheduler(
            config=SchedulerConfig(
                tick_interval=self.settings.tick_interval,
                builtin_worker=True,
            ),
            queue=SQLiteQueue(path),
            persistence=SQLitePersistence(path),
            results=SQLiteResultStore(path),
            coordination=SQLiteCoordination(path),
        )

    @property
    def running(self) -> bool:
        return self._running

    async def start(self) -> None:
        """Start the scheduler engine (idempotent)."""
        if self._running:
            return
        self.settings.ensure_directories()
        if self.settings.scheduler_enabled:
            await self.scheduler.start()
            self._running = True

    async def stop(self) -> None:
        """Stop the scheduler engine (idempotent)."""
        if not self._running:
            return
        await self.scheduler.stop()
        self._running = False

    # ------------------------------------------------------------------ #
    # Health and tasks
    # ------------------------------------------------------------------ #
    async def health(self) -> HealthInfo:
        status = "ok"
        if not self._running:
            status = "degraded"
        return HealthInfo(
            status=status,
            version=__version__,
            scheduler_running=self._running,
            database=str(self.settings.database),
        )

    def list_tasks(self) -> list[TaskInfo]:
        default_queue = self.scheduler.config.default_queue
        definitions = sorted(self.scheduler.registry, key=lambda item: item.name)
        return [
            TaskInfo(
                name=definition.name,
                queue=definition.queue or default_queue,
                description=definition.description,
            )
            for definition in definitions
        ]

    # ------------------------------------------------------------------ #
    # Schedules
    # ------------------------------------------------------------------ #
    async def list_schedules(self, *, limit: int = 50, offset: int = 0) -> SchedulePage:
        page = await self.scheduler.list_schedules(limit=limit, offset=offset)
        return SchedulePage(
            data=[self._schedule_info(record) for record in page.items],
            meta=PageMeta(limit=page.limit, offset=page.offset, total=page.total),
        )

    async def get_schedule(self, schedule_id: str) -> ScheduleInfo:
        return self._schedule_info(await self._require_schedule(schedule_id))

    async def _require_schedule(self, schedule_id: str) -> ScheduleRecord:
        record = await self.scheduler.get_schedule_record(schedule_id)
        if record is None:
            raise ApiError(
                404,
                "schedule_not_found",
                f"schedule {schedule_id!r} does not exist",
                hint="GET /api/schedules lists existing schedules",
            )
        return record

    async def create_schedule(self, payload: ScheduleCreate) -> ScheduleInfo:
        if self.scheduler.registry.get_or_none(payload.task_name) is None:
            raise ApiError(
                422,
                "unknown_task",
                f"task {payload.task_name!r} is not registered",
                hint="GET /api/tasks lists registered task names",
            )
        trigger = payload.trigger
        recurring_options: dict[str, Any] = {
            "args": tuple(payload.args),
            "kwargs": dict(payload.kwargs),
            "queue": payload.queue,
            "description": payload.description,
        }
        if payload.max_runs is not None:
            recurring_options["max_runs"] = payload.max_runs
        if payload.misfire_policy is not None:
            recurring_options["misfire_policy"] = payload.misfire_policy
        if payload.overlap_policy is not None:
            recurring_options["overlap_policy"] = payload.overlap_policy
        try:
            created: Any
            if isinstance(trigger, CronTriggerIn):
                created = await self.scheduler.schedule_cron(
                    payload.task_name,
                    cron=trigger.expr,
                    timezone=trigger.timezone,
                    **recurring_options,
                )
            elif isinstance(trigger, IntervalTriggerIn):
                created = await self.scheduler.schedule_interval(
                    payload.task_name,
                    every=trigger.seconds,
                    fixed_rate=trigger.fixed_rate,
                    **recurring_options,
                )
            else:
                assert isinstance(trigger, OnceTriggerIn)
                created = await self.scheduler.schedule_once(
                    payload.task_name,
                    *payload.args,
                    run_at=trigger.run_at,
                    queue=payload.queue,
                    misfire_policy=payload.misfire_policy or "fire_once",
                    description=payload.description,
                    **payload.kwargs,
                )
        except (ValueError, TypeError, KeyError) as exc:
            raise ApiError(
                422,
                "invalid_trigger",
                f"could not create the schedule: {exc}",
                hint="Check the cron expression, timezone and trigger parameters",
            ) from exc
        record = await self.scheduler.get_schedule_record(created.id)
        if record is None:
            # schedule_once returns a handle to the pre-created invocation, not
            # the persisted schedule; resolve it through the persisted link.
            schedule_id = (await self._schedule_id_index()).get(created.id)
            if schedule_id is not None:
                record = await self.scheduler.get_schedule_record(schedule_id)
        if record is None:  # pragma: no cover - the scheduler just persisted it
            raise ApiError(500, "internal_error", "the schedule was not persisted")
        return self._schedule_info(record)

    async def patch_schedule(self, schedule_id: str, payload: SchedulePatch) -> ScheduleInfo:
        original = await self._require_schedule(schedule_id)
        provided = payload.model_fields_set
        original_status = original.status

        if payload.trigger is not None:
            spec, timezone = self._trigger_spec(payload.trigger)
            try:
                await self.scheduler.reschedule_schedule(
                    schedule_id,
                    trigger=spec,
                    timezone=timezone,
                    queue=payload.queue if "queue" in provided else None,
                    max_runs=payload.max_runs if "max_runs" in provided else None,
                    misfire_policy=(
                        payload.misfire_policy if "misfire_policy" in provided else None
                    ),
                )
            except (ValueError, TypeError, KeyError) as exc:
                raise ApiError(
                    422,
                    "invalid_trigger",
                    f"could not update the trigger: {exc}",
                    hint="Check the cron expression and timezone",
                ) from exc
            if original_status is not ScheduleStatus.ACTIVE:
                # reschedule_schedule reactivates; keep the operator's pause.
                await self.scheduler.persistence.update_schedule_status(
                    schedule_id, original_status
                )

        record = await self._require_schedule(schedule_id)
        changed = False
        if "queue" in provided and payload.trigger is None and payload.queue is not None:
            record.queue = payload.queue
            changed = True
        if "description" in provided:
            record.description = payload.description
            changed = True
        if "max_runs" in provided and payload.trigger is None:
            record.max_runs = payload.max_runs
            changed = True
        if "misfire_policy" in provided and payload.trigger is None:
            record.misfire_policy = payload.misfire_policy or record.misfire_policy
            changed = True
        if changed:
            await self.scheduler.persistence.save_schedule(record)

        if payload.enabled is not None:
            if payload.enabled and record.status is not ScheduleStatus.ACTIVE:
                await self.scheduler.resume_schedule(schedule_id, actor="webadmin")
            elif not payload.enabled and record.status is not ScheduleStatus.PAUSED:
                await self.scheduler.pause_schedule(schedule_id, actor="webadmin")
        return await self.get_schedule(schedule_id)

    async def delete_schedule(self, schedule_id: str) -> None:
        await self._require_schedule(schedule_id)
        await self.scheduler.delete_schedule(schedule_id, actor="webadmin")

    async def pause_schedule(self, schedule_id: str) -> ScheduleInfo:
        record = await self._require_schedule(schedule_id)
        if record.status is not ScheduleStatus.PAUSED:
            await self.scheduler.pause_schedule(schedule_id, actor="webadmin")
        return await self.get_schedule(schedule_id)

    async def resume_schedule(self, schedule_id: str) -> ScheduleInfo:
        record = await self._require_schedule(schedule_id)
        if record.status is not ScheduleStatus.ACTIVE:
            await self.scheduler.resume_schedule(schedule_id, actor="webadmin")
        return await self.get_schedule(schedule_id)

    async def run_now(self, schedule_id: str) -> RunInfo:
        """Dispatch the schedule's task immediately as a real invocation.

        taskflow's public ``Scheduler`` has no "fire this schedule now" entry
        point, so the invocation is built exactly like an engine fire (same
        fields, same ``_submit`` dispatch path) and attributed to the schedule.
        """
        record = await self._require_schedule(schedule_id)
        if self.scheduler.registry.get_or_none(record.task_name) is None:
            raise ApiError(
                409,
                "task_not_registered",
                f"task {record.task_name!r} is no longer registered",
                hint="Register the task before running the schedule",
            )
        now = await self.scheduler.persistence.now()
        invocation = TaskInvocation(
            id=new_id("inv"),
            task_name=record.task_name,
            args=tuple(record.args or ()),
            kwargs=dict(record.kwargs or {}),
            queue=record.queue,
            priority=record.priority,
            status=TaskState.QUEUED,
            created_at=now,
            scheduled_at=now,
            correlation_id=record.correlation_id,
            tenant=getattr(record, "tenant", None),
            tags=tuple(record.tags or ()),
            schedule_id=record.id,
            scheduled_fire_time=now,
            headers={Headers.SCHEMA_VERSION: "1"},
        )
        message = TaskMessage(
            id=new_id("msg"),
            invocation_id=invocation.id,
            task_name=invocation.task_name,
            queue=invocation.queue,
            priority=invocation.priority,
            attempt=0,
            headers=dict(invocation.headers),
            created_at=now,
        )
        # Same dispatch path the scheduling engine uses for a due fire.
        await self.scheduler._submit(invocation, message)
        try:
            await self.scheduler.persistence.append_audit(
                AuditRecord(
                    id=new_id("aud"),
                    at=now,
                    actor="webadmin",
                    action="schedule.run_now",
                    target_type="schedule",
                    target_id=record.id,
                    details={"invocation_id": invocation.id},
                )
            )
        except Exception:  # pragma: no cover - audit is best effort
            logger.warning("could not append audit record for run-now", exc_info=True)
        return self._run_info(invocation)

    # ------------------------------------------------------------------ #
    # Runs
    # ------------------------------------------------------------------ #
    async def list_runs(
        self,
        *,
        schedule_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> RunPage:
        state = self._parse_status(status)
        page = await self.scheduler.persistence.list_invocations(
            InvocationFilter(schedule_id=schedule_id, status=state),
            limit=limit,
            offset=offset,
        )
        invocations: list[TaskInvocation] = list(page.items)
        schedule_ids: dict[str, str] = {}
        if any(invocation.schedule_id is None for invocation in invocations):
            schedule_ids = await self._schedule_id_index()
        return RunPage(
            data=[
                self._run_info(
                    invocation,
                    schedule_id=invocation.schedule_id or schedule_ids.get(invocation.id),
                )
                for invocation in invocations
            ],
            meta=PageMeta(limit=page.limit, offset=page.offset, total=page.total),
        )

    async def get_run(self, run_id: str) -> RunInfo:
        invocation = await self.scheduler.persistence.get_invocation(run_id)
        if invocation is None:
            raise ApiError(
                404,
                "run_not_found",
                f"run {run_id!r} does not exist",
                hint="GET /api/runs lists recorded runs",
            )
        history = await self.scheduler.persistence.get_execution_history(run_id, limit=50)
        executions: list[Any] = list(history.items)
        latest = executions[-1] if executions else None
        schedule_id = invocation.schedule_id
        if schedule_id is None:
            schedule_id = (await self._schedule_id_index()).get(invocation.id)
        return self._run_info(invocation, execution=latest, schedule_id=schedule_id)

    def _parse_status(self, status: str | None) -> TaskState | None:
        if status is None:
            return None
        try:
            return TaskState(status)
        except ValueError as exc:
            valid = ", ".join(item.value for item in TaskState)
            raise ApiError(
                422,
                "invalid_status",
                f"unknown run status {status!r}",
                hint=f"valid statuses: {valid}",
            ) from exc

    async def _schedule_id_index(self) -> dict[str, str]:
        """Map pre-created invocation ids to their schedule ids.

        ``schedule_once`` creates the invocation before the schedule and the
        fire path does not copy ``schedule_id`` onto it; the persisted link is
        ``ScheduleRecord.options["invocation_id"]``.
        """
        page = await self.scheduler.list_schedules(limit=1000)
        index: dict[str, str] = {}
        for record in page.items:
            invocation_id = (record.options or {}).get("invocation_id")
            if invocation_id:
                index[str(invocation_id)] = record.id
        return index

    # ------------------------------------------------------------------ #
    # Stats
    # ------------------------------------------------------------------ #
    async def stats(self) -> StatsInfo:
        page = await self.scheduler.list_schedules(limit=1000)
        records: list[ScheduleRecord] = list(page.items)
        schedule_counts = Counter(record.status.value for record in records)
        run_counts = await self.scheduler.persistence.count_by_status(tuple(TaskState))
        runs_by_status = {key: int(value) for key, value in run_counts.items()}
        active = [
            record
            for record in records
            if record.status is ScheduleStatus.ACTIVE and record.next_run_at is not None
        ]
        active.sort(
            key=lambda record: record.next_run_at.timestamp() if record.next_run_at else 0.0
        )
        upcoming = [
            UpcomingRun(
                schedule_id=record.id,
                task_name=record.task_name,
                next_fire_at=record.next_run_at,
            )
            for record in active[:10]
            if record.next_run_at is not None
        ]
        return StatsInfo(
            schedules=ScheduleCounters(total=len(records), by_status=dict(schedule_counts)),
            runs=RunCounters(total=sum(runs_by_status.values()), by_status=runs_by_status),
            upcoming=upcoming,
        )

    # ------------------------------------------------------------------ #
    # Mapping helpers
    # ------------------------------------------------------------------ #
    def _trigger_spec(self, trigger: TriggerIn) -> tuple[dict[str, Any], str]:
        """Translate the console trigger shape to taskflow's persisted spec."""
        if isinstance(trigger, CronTriggerIn):
            return (
                {
                    "type": "cron",
                    "expression": trigger.expr,
                    "timezone": trigger.timezone,
                },
                trigger.timezone,
            )
        if isinstance(trigger, IntervalTriggerIn):
            return (
                {
                    "type": "interval",
                    "every": trigger.seconds,
                    "fixed_rate": trigger.fixed_rate,
                },
                "UTC",
            )
        assert isinstance(trigger, OnceTriggerIn)
        return (
            {"type": "once", "run_at": trigger.run_at.isoformat()},
            "UTC",
        )

    def _trigger_contract(self, record: ScheduleRecord) -> dict[str, Any]:
        """Translate taskflow's persisted trigger spec to the console shape.

        Known kinds are normalized; kinds the console does not model yet
        (calendar/composite/event) are passed through with ``kind`` equal to
        the stored type so no data is invented or dropped.
        """
        spec = dict(record.trigger or {})
        trigger_type = spec.get("type")
        if trigger_type == "cron":
            return {
                "kind": "cron",
                "expr": spec.get("expression", ""),
                "timezone": spec.get("timezone") or record.timezone,
            }
        if trigger_type == "interval":
            return {
                "kind": "interval",
                "seconds": spec.get("every"),
                "fixed_rate": bool(spec.get("fixed_rate", True)),
            }
        if trigger_type == "once":
            return {"kind": "once", "run_at": spec.get("run_at")}
        return {
            "kind": trigger_type or "unknown",
            **{key: value for key, value in spec.items() if key != "type"},
        }

    def _schedule_info(self, record: ScheduleRecord) -> ScheduleInfo:
        return ScheduleInfo(
            id=record.id,
            task_name=record.task_name,
            trigger=self._trigger_contract(record),
            enabled=record.status is ScheduleStatus.ACTIVE,
            status=record.status.value,
            next_fire_at=record.next_run_at,
            created_at=record.created_at,
            updated_at=record.updated_at,
            queue=record.queue,
            description=record.description,
            stats=ScheduleStats(run_count=record.run_count, last_fire_at=record.last_run_at),
        )

    def _run_info(
        self,
        invocation: TaskInvocation,
        *,
        execution: Any | None = None,
        schedule_id: str | None = None,
    ) -> RunInfo:
        resolved_schedule_id = invocation.schedule_id if schedule_id is None else schedule_id
        duration_ms: int | None = None
        error: str | None = invocation.last_error
        if execution is not None:
            if execution.duration is not None:
                duration_ms = round(float(execution.duration) * 1000)
            if execution.error:
                error = execution.error
        if duration_ms is None and invocation.started_at and invocation.finished_at:
            delta = invocation.finished_at - invocation.started_at
            duration_ms = round(delta.total_seconds() * 1000)
        return RunInfo(
            id=invocation.id,
            schedule_id=resolved_schedule_id,
            task_name=invocation.task_name,
            status=invocation.status.value,
            started_at=invocation.started_at,
            finished_at=invocation.finished_at,
            duration_ms=duration_ms,
            error=error,
            queue=invocation.queue,
            attempts=invocation.attempts,
        )
