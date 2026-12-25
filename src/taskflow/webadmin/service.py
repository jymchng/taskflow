"""Service layer: a real taskflow Scheduler behind the web console API.

The service owns (unless one is injected) a :class:`~taskflow.scheduler.scheduler.Scheduler`
whose queue, persistence, results and coordination all live in one SQLite
database inside a configurable data directory. Schedules created through the
API are ordinary persisted schedules, so the engine fires them and every fire
is recorded as a task invocation (the console's "run").
"""

from __future__ import annotations

import inspect
import json
import logging
from collections import Counter
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from pydantic_core import to_json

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
from taskflow.core.task import TaskDefinition
from taskflow.persistence.models import AuditRecord, ScheduleRecord
from taskflow.persistence.protocols import InvocationFilter
from taskflow.results.protocols import ResultRecord
from taskflow.scheduler.scheduler import Scheduler
from taskflow.webadmin.errors import ApiError
from taskflow.webadmin.schemas import (
    CronTriggerIn,
    EngineCounters,
    HealthInfo,
    IntervalTriggerIn,
    LastTickInfo,
    NextRunsInfo,
    OnceTriggerIn,
    PageMeta,
    RunCounters,
    RunInfo,
    RunPage,
    ScheduleCounters,
    ScheduleCreate,
    ScheduleInfo,
    ScheduleNextRuns,
    SchedulePage,
    SchedulePatch,
    SchedulerInfo,
    ScheduleStats,
    StatsInfo,
    SubmissionCreate,
    SubmissionInfo,
    TaskInfo,
    TickTiming,
    TriggerIn,
    UpcomingRun,
    WorkerAdaptiveInfo,
    WorkerPoolInfo,
    WorkflowDetail,
    WorkflowFanoutState,
    WorkflowGraphEdge,
    WorkflowGraphInfo,
    WorkflowGraphNode,
    WorkflowInfo,
    WorkflowPage,
    WorkflowStepState,
)
from taskflow.webadmin.settings import Settings
from taskflow.webadmin.tasks import DEMO_TASKS

__all__ = ["WebAdminService"]

logger = logging.getLogger("taskflow.webadmin")

#: Tag stamped on invocations created through the remote submission API so
#: ``GET /api/submissions`` lists submissions only, not schedule-fired runs.
SUBMISSION_TAG = "submission"

#: Statuses a persisted workflow execution can carry (documented vocabulary of
#: the workflow runtime's document; used to validate the list filter).
WORKFLOW_STATUSES = (
    "running",
    "suspended",
    "compensating",
    "completed",
    "failed",
    "cancelled",
    "compensated",
)

#: Keyword names consumed by ``Scheduler.enqueue`` as dispatch options; a task
#: parameter with one of these names must be passed positionally instead.
_RESERVED_KWARGS = frozenset(
    {
        "args",
        "correlation_id",
        "delay",
        "idempotency_key",
        "options",
        "parent_task_id",
        "priority",
        "queue",
        "retries",
        "tags",
        "tenant",
        "timeout",
        "workflow_id",
    }
)


def _is_json_encodable(value: Any) -> bool:
    """Whether the API's response encoder accepts *value*."""
    try:
        to_json(value)
    except (TypeError, ValueError):  # includes PydanticSerializationError
        return False
    return True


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
                dispatch_batch_size=self.settings.dispatch_batch_size,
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

    async def list_workers(self) -> list[WorkerPoolInfo]:
        """Live pool metrics for the scheduler's built-in worker (if any)."""
        worker = self.scheduler.builtin_worker
        if worker is None:
            return []
        metrics = await worker.pool_metrics()
        return [
            WorkerPoolInfo(
                worker_id=metrics["worker_id"],
                state=metrics["state"],
                queues=list(metrics["queues"]),
                concurrency=metrics["concurrency"],
                active=metrics["active"],
                claimed=metrics["claimed"],
                executed=metrics["executed"],
                failed=metrics["failed"],
                queue_depth=metrics["queue_depth"],
                queue_depths=metrics["queue_depths"],
                p95_latency_ms=metrics["p95_latency_ms"],
                adaptive=WorkerAdaptiveInfo(**metrics["adaptive"]),
            )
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
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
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
            except (ValueError, TypeError, KeyError, OverflowError) as exc:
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

    # ------------------------------------------------------------------ #
    # Workflows
    # ------------------------------------------------------------------ #
    async def list_workflows(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> WorkflowPage:
        """One page of persisted workflow executions, newest first."""
        state = self._parse_workflow_status(status)
        page = await self.scheduler.list_workflows(status=state, limit=limit, offset=offset)
        return WorkflowPage(
            data=[self._workflow_info(document) for document in page.items],
            meta=PageMeta(limit=page.limit, offset=page.offset, total=page.total),
        )

    async def get_workflow(self, workflow_id: str) -> WorkflowDetail:
        """One workflow execution with its per-step state map."""
        document = await self._require_workflow(workflow_id)
        info = self._workflow_info(document)
        raw_steps = (document.get("state") or {}).get("steps") or {}
        steps = {name: self._workflow_step_state(state) for name, state in raw_steps.items()}
        return WorkflowDetail(**info.model_dump(), steps=steps)

    async def workflow_graph(self, workflow_id: str) -> WorkflowGraphInfo:
        """Serializable DAG (nodes, edges, statuses) of one workflow execution."""
        graph = await self.scheduler.workflow_graph(workflow_id)
        if graph is None:
            raise self._workflow_not_found(workflow_id)
        return WorkflowGraphInfo(
            workflow_id=str(graph.get("workflow_id") or workflow_id),
            name=graph.get("name"),
            version=graph.get("version"),
            status=str(graph.get("status") or "unknown"),
            nodes=[WorkflowGraphNode(**node) for node in graph.get("nodes") or ()],
            edges=[WorkflowGraphEdge(**edge) for edge in graph.get("edges") or ()],
        )

    async def _require_workflow(self, workflow_id: str) -> dict[str, Any]:
        document = await self.scheduler.get_workflow(workflow_id)
        if document is None:
            raise self._workflow_not_found(workflow_id)
        return document

    @staticmethod
    def _workflow_not_found(workflow_id: str) -> ApiError:
        return ApiError(
            404,
            "workflow_not_found",
            f"workflow {workflow_id!r} does not exist",
            hint="GET /api/workflows lists recorded workflows",
        )

    def _parse_workflow_status(self, status: str | None) -> str | None:
        if status is None:
            return None
        if status not in WORKFLOW_STATUSES:
            valid = ", ".join(WORKFLOW_STATUSES)
            raise ApiError(
                422,
                "invalid_status",
                f"unknown workflow status {status!r}",
                hint=f"valid statuses: {valid}",
            )
        return status

    @staticmethod
    def _workflow_info(document: dict[str, Any]) -> WorkflowInfo:
        definition = document.get("definition") or {}
        step_state = (document.get("state") or {}).get("steps") or {}
        counts = Counter(info.get("status", "pending") for info in step_state.values())
        return WorkflowInfo(
            id=str(document.get("id") or ""),
            name=definition.get("name"),
            version=definition.get("version"),
            status=str(document.get("status") or "unknown"),
            step_count=len(step_state),
            steps_by_status=dict(counts),
        )

    @staticmethod
    def _workflow_step_state(state: dict[str, Any]) -> WorkflowStepState:
        compensation = state.get("compensation") or {}
        return WorkflowStepState(
            status=state.get("status", "pending"),
            invocation_id=state.get("invocation_id"),
            error=state.get("error"),
            compensation_status=compensation.get("status"),
            fanout=[
                WorkflowFanoutState(
                    name=member.get("name", ""),
                    status=member.get("status", "pending"),
                    invocation_id=member.get("invocation_id"),
                )
                for member in state.get("fanout") or ()
            ],
        )

    # ------------------------------------------------------------------ #
    # Remote submissions
    # ------------------------------------------------------------------ #
    async def submit(self, payload: SubmissionCreate) -> tuple[SubmissionInfo, bool]:
        """Queue one task invocation; returns ``(info, deduplicated)``.

        The task must be registered and the supplied arguments must bind to
        its signature. With an ``idempotency_key`` the scheduler's persisted
        deduplication is reused: a replay returns the original submission
        instead of dispatching a second invocation.
        """
        definition = self.scheduler.registry.get_or_none(payload.task_name)
        if definition is None:
            raise ApiError(
                422,
                "unknown_task",
                f"task {payload.task_name!r} is not registered",
                hint="GET /api/tasks lists registered task names",
            )
        self._validate_arguments(definition, payload.args, payload.kwargs)
        reserved = sorted(set(payload.kwargs) & _RESERVED_KWARGS)
        if reserved:
            raise ApiError(
                422,
                "reserved_kwarg",
                f"task arguments {reserved} collide with dispatch options",
                hint="pass these values positionally or rename the task parameters",
            )
        if payload.idempotency_key:
            # Same key format the scheduler uses for its own deduplication.
            existing = await self.scheduler.persistence.get_idempotent_invocation(
                self.scheduler._idempotency_key(definition, payload.idempotency_key)
            )
            if existing is not None:
                return await self.get_submission(existing.id), True
        try:
            handle = await self.scheduler.enqueue(
                definition,
                *payload.args,
                queue=payload.queue,
                priority=payload.priority,
                delay=payload.delay,
                idempotency_key=payload.idempotency_key,
                tags=(SUBMISSION_TAG,),
                **payload.kwargs,
            )
        except (TypeError, ValueError, KeyError) as exc:
            raise ApiError(
                422,
                "invalid_submission",
                f"could not submit the task: {exc}",
                hint="check the task arguments and dispatch options",
            ) from exc
        invocation = await self.scheduler.persistence.get_invocation(handle.id)
        if invocation is None:  # pragma: no cover - the scheduler just persisted it
            raise ApiError(500, "internal_error", "the submission was not persisted")
        return await self._submission_info(invocation), False

    async def get_submission(self, submission_id: str) -> SubmissionInfo:
        return await self._submission_info(await self._require_submission(submission_id))

    async def list_submissions(
        self,
        *,
        status: str | None = None,
        task: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[SubmissionInfo]:
        state = self._parse_status(status)
        page = await self.scheduler.persistence.list_invocations(
            InvocationFilter(
                status=state,
                task_name=task,
                tags=(SUBMISSION_TAG,),
            ),
            limit=limit,
            offset=offset,
        )
        return [await self._submission_info(invocation) for invocation in page.items]

    async def cancel_submission(self, submission_id: str) -> SubmissionInfo:
        """Cancel a submission that has not started, or stop one running here.

        One that runs in another process, or has finished, is a conflict.
        """
        invocation = await self._require_submission(submission_id)
        if invocation.is_terminal() or invocation.status in (
            TaskState.FAILED,
            TaskState.TIMED_OUT,
        ):
            raise ApiError(
                409,
                "not_cancellable",
                f"submission {submission_id!r} is already {invocation.status.value}",
                hint="only pending, queued or retrying submissions can be cancelled",
            )
        cancelled = await self.scheduler.handle_cancel(submission_id, actor="webadmin")
        if not cancelled:
            current = await self._require_submission(submission_id)
            active = current.status in (TaskState.CLAIMED, TaskState.RUNNING)
            raise ApiError(
                409,
                "not_cancellable",
                f"submission {submission_id!r} is already {current.status.value}",
                hint=(
                    "only the process that runs a task can stop it; this one runs in "
                    "another process or is just finishing"
                    if active
                    else "it changed before it could be cancelled"
                ),
            )
        return await self.get_submission(submission_id)

    async def _require_submission(self, submission_id: str) -> TaskInvocation:
        invocation = await self.scheduler.persistence.get_invocation(submission_id)
        if invocation is None:
            raise ApiError(
                404,
                "submission_not_found",
                f"submission {submission_id!r} does not exist",
                hint="GET /api/submissions lists recent submissions",
            )
        return invocation

    @staticmethod
    def _validate_arguments(
        definition: TaskDefinition,
        args: Sequence[Any],
        kwargs: dict[str, Any],
    ) -> None:
        """Reject arguments that do not bind to the task's signature."""
        try:
            signature = inspect.signature(definition.func)
        except (TypeError, ValueError):  # pragma: no cover - exotic callables
            return
        parameters = [p for p in signature.parameters.values() if p.name != "context"]
        signature = signature.replace(parameters=parameters)
        try:
            signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise ApiError(
                422,
                "invalid_arguments",
                f"arguments do not match task {definition.name!r}: {exc}",
                hint="inspect the task signature or call the task locally first",
            ) from exc

    async def _submission_info(self, invocation: TaskInvocation) -> SubmissionInfo:
        result, error = await self._outcome(invocation)
        return SubmissionInfo(
            id=invocation.id,
            invocation_id=invocation.id,
            task_name=invocation.task_name,
            status=invocation.status.value,
            queue=invocation.queue,
            priority=invocation.priority,
            submitted_at=invocation.created_at,
            scheduled_at=invocation.scheduled_at,
            started_at=invocation.started_at,
            finished_at=invocation.finished_at,
            attempts=invocation.attempts,
            result=result,
            error=error or invocation.last_error,
            arguments_error=invocation.arguments_error,
        )

    async def _outcome(self, invocation: TaskInvocation) -> tuple[Any, str | None]:
        """Decode the stored result: ``(value, error)``.

        Only a successful return yields a value; exception, cancelled and
        timeout markers yield their human-readable error instead.
        """
        record = await self.scheduler.results.get_result(invocation.id)
        if record is None:
            return None, invocation.last_error
        try:
            value = self.scheduler.serializers.get(record.format).deserialize(record.payload)
        except Exception:  # pragma: no cover - corrupt/unknown serializer payload
            logger.warning("could not decode result for %s", invocation.id, exc_info=True)
            return None, invocation.last_error or "result could not be decoded"
        if record.result_type == "return":
            return self._json_result(record, value)
        return None, self._result_error(record.result_type, value)

    @staticmethod
    def _json_result(record: ResultRecord, value: Any) -> tuple[Any, str | None]:
        """Keep a return value the response cannot encode from failing the request.

        Task results may hold values JSON has no form for (binary data, for
        example). Those are returned in the tagged form the JSON serializer
        stored, which is lossless; without one, an error says so instead.
        """
        if _is_json_encodable(value):
            return value, None
        if record.format == "json":
            try:
                stored = json.loads(record.payload)
            except ValueError:  # pragma: no cover - it was decoded just before
                stored = None
            if stored is not None and _is_json_encodable(stored):
                return stored, None
        return None, "result cannot be represented as JSON"

    @staticmethod
    def _result_error(result_type: str, value: Any) -> str:
        if result_type == "cancelled":
            return "task was cancelled"
        if result_type == "timeout":
            if isinstance(value, dict) and value.get("error"):
                return str(value["error"])
            return "task timed out"
        if isinstance(value, dict):
            message = str(value.get("error") or "task failed")
            exc_type = value.get("exc_type")
            return f"{exc_type}: {message}" if exc_type else message
        return str(value)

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
    # Scheduler introspection
    # ------------------------------------------------------------------ #
    async def scheduler_info(self) -> SchedulerInfo:
        """Engine counters/timing plus the effective tuning knobs."""
        engine = await self.scheduler.get_engine_stats()
        counters = timing = last_tick = None
        if engine is not None:
            counters = EngineCounters(
                **{name: engine[name] for name in EngineCounters.model_fields}
            )
            timing = TickTiming(
                last_ms=engine["tick_timing_ms"]["last"],
                avg_ms=engine["tick_timing_ms"]["avg"],
                max_ms=engine["tick_timing_ms"]["max"],
            )
            last_tick = LastTickInfo(**engine["last_tick"])
        return SchedulerInfo(
            running=self._running,
            tick_interval=self.scheduler.config.tick_interval,
            dispatch_batch_size=self.scheduler.config.dispatch_batch_size,
            counters=counters,
            tick_timing=timing,
            last_tick=last_tick,
        )

    async def next_runs(self, *, occurrences: int = 5, limit: int = 50) -> NextRunsInfo:
        """Upcoming fire times per schedule, computed without dispatching."""
        if not self._running:
            raise ApiError(
                409,
                "scheduler_not_running",
                "the scheduler is not running; next-run previews need the engine",
                hint="start the console with TASKFLOW_WEBADMIN_SCHEDULER=true",
            )
        page = await self.scheduler.list_schedules(limit=limit)
        schedules: list[ScheduleNextRuns] = []
        for record in page.items:
            upcoming: list[datetime] = []
            if record.status is not ScheduleStatus.COMPLETED:
                try:
                    upcoming = await self.scheduler.preview_schedule(
                        record.id, occurrences=occurrences
                    )
                except Exception:
                    logger.warning(
                        "could not preview schedule %s", record.id, exc_info=True
                    )
            schedules.append(
                ScheduleNextRuns(
                    schedule_id=record.id,
                    task_name=record.task_name,
                    status=record.status.value,
                    next_fire_at=record.next_run_at,
                    upcoming=upcoming,
                )
            )
        schedules.sort(
            key=lambda item: (
                item.next_fire_at is None,
                item.next_fire_at.timestamp() if item.next_fire_at else 0.0,
            )
        )
        return NextRunsInfo(
            generated_at=await self.scheduler.persistence.now(),
            occurrences=occurrences,
            schedules=schedules,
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
            arguments_error=record.arguments_error,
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
            arguments_error=invocation.arguments_error,
        )
