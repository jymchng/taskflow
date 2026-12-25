"""HTTP routes for the web console API (all JSON under ``/api``)."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi import status as http_status

from taskflow.webadmin.auth import require_api_token
from taskflow.webadmin.body_limit import LimitedBodyRoute
from taskflow.webadmin.schemas import (
    MAX_OFFSET,
    ErrorResponse,
    HealthInfo,
    NextRunsInfo,
    RunInfo,
    RunPage,
    ScheduleCreate,
    ScheduleInfo,
    SchedulePage,
    SchedulePatch,
    SchedulerInfo,
    StatsInfo,
    SubmissionCreate,
    SubmissionInfo,
    TaskInfo,
    WorkerPoolInfo,
    WorkflowDetail,
    WorkflowGraphInfo,
    WorkflowPage,
)
from taskflow.webadmin.service import WebAdminService

__all__ = ["get_service", "router"]


def get_service(request: Request) -> WebAdminService:
    """FastAPI dependency returning the app's service instance."""
    service: WebAdminService = request.app.state.service
    return service


ServiceDep = Annotated[WebAdminService, Depends(get_service)]

LimitParam = Annotated[
    int,
    Query(ge=1, le=500, description="Maximum number of items to return (1..500)."),
]
OffsetParam = Annotated[
    int,
    Query(
        ge=0,
        le=MAX_OFFSET,
        description="Number of items to skip before the page starts.",
    ),
]

# Documented error contract. FastAPI's automatic 422 is replaced by the same
# envelope the API actually returns.
_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "Resource not found."},
}
_INVALID: dict[int | str, dict[str, object]] = {
    422: {"model": ErrorResponse, "description": "Invalid request or state."},
}
_SERVER: dict[int | str, dict[str, object]] = {
    500: {"model": ErrorResponse, "description": "Unexpected server error."},
}

router = APIRouter(prefix="/api", route_class=LimitedBodyRoute)
# Changes need the API token through `auth.TokenForChanges`. Submissions need it
# for reading too, hence this dependency; when no API token is
# configured `require_api_token` is a no-op (open localhost default).
submissions_router = APIRouter(
    route_class=LimitedBodyRoute,
    prefix="/submissions",
    tags=["submissions"],
    dependencies=[Depends(require_api_token)],
)


@router.get("/health", response_model=HealthInfo, tags=["health"])
async def health(service: ServiceDep) -> HealthInfo:
    """Liveness/readiness summary of the console and its scheduler."""
    return await service.health()


@router.get("/tasks", response_model=list[TaskInfo], tags=["tasks"])
async def list_tasks(service: ServiceDep) -> list[TaskInfo]:
    """Registered task definitions available to schedules."""
    return service.list_tasks()


@router.get("/workers", response_model=list[WorkerPoolInfo], tags=["workers"])
async def list_workers(service: ServiceDep) -> list[WorkerPoolInfo]:
    """Live worker pool metrics: concurrency, counters, queue depth, p95."""
    return await service.list_workers()


@router.get(
    "/schedules",
    response_model=SchedulePage,
    responses={**_INVALID, **_SERVER},
    tags=["schedules"],
)
async def list_schedules(
    service: ServiceDep,
    limit: LimitParam = 50,
    offset: OffsetParam = 0,
) -> SchedulePage:
    """One page of persisted schedules, soonest fire first."""
    return await service.list_schedules(limit=limit, offset=offset)


@router.post(
    "/schedules",
    response_model=ScheduleInfo,
    status_code=http_status.HTTP_201_CREATED,
    tags=["schedules"],
)
async def create_schedule(payload: ScheduleCreate, service: ServiceDep) -> ScheduleInfo:
    """Create a persisted schedule (cron, interval or one-shot)."""
    return await service.create_schedule(payload)


@router.get("/schedules/{schedule_id}", response_model=ScheduleInfo, tags=["schedules"])
async def get_schedule(schedule_id: str, service: ServiceDep) -> ScheduleInfo:
    """One schedule by id."""
    return await service.get_schedule(schedule_id)


@router.patch("/schedules/{schedule_id}", response_model=ScheduleInfo, tags=["schedules"])
async def patch_schedule(
    schedule_id: str, payload: SchedulePatch, service: ServiceDep
) -> ScheduleInfo:
    """Update a schedule's trigger, queue, description, limits or enabled state."""
    return await service.patch_schedule(schedule_id, payload)


@router.delete(
    "/schedules/{schedule_id}",
    status_code=http_status.HTTP_204_NO_CONTENT,
    response_class=Response,
    tags=["schedules"],
)
async def delete_schedule(schedule_id: str, service: ServiceDep) -> Response:
    """Delete a schedule permanently."""
    await service.delete_schedule(schedule_id)
    return Response(status_code=http_status.HTTP_204_NO_CONTENT)


@router.post("/schedules/{schedule_id}/pause", response_model=ScheduleInfo, tags=["schedules"])
async def pause_schedule(schedule_id: str, service: ServiceDep) -> ScheduleInfo:
    """Pause a schedule (kept, but no fires until resumed)."""
    return await service.pause_schedule(schedule_id)


@router.post("/schedules/{schedule_id}/resume", response_model=ScheduleInfo, tags=["schedules"])
async def resume_schedule(schedule_id: str, service: ServiceDep) -> ScheduleInfo:
    """Resume a paused schedule and recompute its next fire."""
    return await service.resume_schedule(schedule_id)


@router.post(
    "/schedules/{schedule_id}/run-now",
    response_model=RunInfo,
    status_code=http_status.HTTP_202_ACCEPTED,
    tags=["schedules"],
)
async def run_now(schedule_id: str, service: ServiceDep) -> RunInfo:
    """Dispatch the schedule's task immediately and return the queued run."""
    return await service.run_now(schedule_id)


@router.get(
    "/runs",
    response_model=RunPage,
    responses={**_INVALID, **_SERVER},
    tags=["runs"],
)
async def list_runs(
    service: ServiceDep,
    schedule_id: str | None = None,
    status: str | None = None,
    limit: LimitParam = 50,
    offset: OffsetParam = 0,
) -> RunPage:
    """One page of recorded runs, newest first, filterable by schedule and status."""
    return await service.list_runs(
        schedule_id=schedule_id, status=status, limit=limit, offset=offset
    )


@router.get(
    "/runs/{run_id}",
    response_model=RunInfo,
    responses={**_NOT_FOUND, **_SERVER},
    tags=["runs"],
)
async def get_run(run_id: str, service: ServiceDep) -> RunInfo:
    """One run by id, enriched with its latest execution attempt."""
    return await service.get_run(run_id)


@router.get(
    "/workflows",
    response_model=WorkflowPage,
    responses={**_INVALID, **_SERVER},
    tags=["workflows"],
)
async def list_workflows(
    service: ServiceDep,
    status: str | None = None,
    limit: LimitParam = 50,
    offset: OffsetParam = 0,
) -> WorkflowPage:
    """One page of recorded workflow executions, newest first, filterable by status."""
    return await service.list_workflows(status=status, limit=limit, offset=offset)


@router.get(
    "/workflows/{workflow_id}",
    response_model=WorkflowDetail,
    responses={**_NOT_FOUND, **_SERVER},
    tags=["workflows"],
)
async def get_workflow(workflow_id: str, service: ServiceDep) -> WorkflowDetail:
    """One workflow execution with its per-step state map."""
    return await service.get_workflow(workflow_id)


@router.get(
    "/workflows/{workflow_id}/graph",
    response_model=WorkflowGraphInfo,
    responses={**_NOT_FOUND, **_SERVER},
    tags=["workflows"],
)
async def get_workflow_graph(workflow_id: str, service: ServiceDep) -> WorkflowGraphInfo:
    """Serializable DAG view (nodes, edges, statuses) of one workflow execution."""
    return await service.workflow_graph(workflow_id)


@submissions_router.post(
    "",
    response_model=SubmissionInfo,
    status_code=http_status.HTTP_201_CREATED,
)
async def create_submission(
    payload: SubmissionCreate,
    service: ServiceDep,
    response: Response,
) -> SubmissionInfo:
    """Submit a task for remote execution (``201``; ``200`` on idempotent replay)."""
    submission, deduplicated = await service.submit(payload)
    if deduplicated:
        response.status_code = http_status.HTTP_200_OK
    return submission


@submissions_router.get("", response_model=list[SubmissionInfo])
async def list_submissions(
    service: ServiceDep,
    status: str | None = None,
    task: str | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0, le=MAX_OFFSET),
) -> list[SubmissionInfo]:
    """Recent submissions, newest first, filterable by status and task name.

    ``limit``/``offset`` window the list; the response is a bare array, so a
    caller pages by asking for ``limit`` items at ``offset`` until a short page
    comes back.
    """
    return await service.list_submissions(
        status=status, task=task, limit=limit, offset=offset
    )


@submissions_router.get("/{submission_id}", response_model=SubmissionInfo)
async def get_submission(submission_id: str, service: ServiceDep) -> SubmissionInfo:
    """One submission with its status, result/error and timestamps."""
    return await service.get_submission(submission_id)


@submissions_router.delete("/{submission_id}", response_model=SubmissionInfo)
async def cancel_submission(submission_id: str, service: ServiceDep) -> SubmissionInfo:
    """Cancel a submission that has not started, or ask one that runs in this process to stop.

    ``409`` once it has finished, or while it runs in another process.
    """
    return await service.cancel_submission(submission_id)


router.include_router(submissions_router)


@router.get("/stats", response_model=StatsInfo, tags=["stats"])
async def stats(service: ServiceDep) -> StatsInfo:
    """Schedule and run counters plus the upcoming fires."""
    return await service.stats()


@router.get("/scheduler", response_model=SchedulerInfo, tags=["scheduler"])
async def scheduler_info(service: ServiceDep) -> SchedulerInfo:
    """Engine counters, tick timing and the effective tuning knobs."""
    return await service.scheduler_info()


@router.get("/scheduler/next-runs", response_model=NextRunsInfo, tags=["scheduler"])
async def next_runs(
    service: ServiceDep,
    occurrences: int = Query(default=5, ge=1, le=50),
    limit: int = Query(default=50, ge=1, le=500),
) -> NextRunsInfo:
    """Preview the next N fire times of every schedule (debug, no dispatch)."""
    return await service.next_runs(occurrences=occurrences, limit=limit)
