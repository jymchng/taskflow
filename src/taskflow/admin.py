"""Administration API: authorized management operations over a Scheduler.

``AdminAPI`` groups the management surface behind an authorization checkpoint
(PRD 15 / SEC-001) and an audit trail (SEC-005). It never re-implements
scheduler logic; it guards it:

* every mutating call declares the :class:`~taskflow.authz.Permission` it
  requires and the target record;
* authorization is checked *before* the operation runs;
* the operation (who, what, outcome) is audited through the persistence
  backend's append-only audit log;
* inspection output passes through payload redaction (SEC-004).

Example::

    authorizer = DefaultAuthorizer()
    admin = AdminAPI(scheduler, authorizer=authorizer)
    await admin.retry_task(Principal("alice", roles=(Role.OPERATOR,)), invocation_id)
"""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

from taskflow.authz import (
    AuthorizationError,
    Authorizer,
    DefaultAuthorizer,
    Permission,
    Principal,
)
from taskflow.secrets import REDACTED, redact_arguments

__all__ = ["AdminAPI"]


class AdminAPI:
    """Authorized façade for task/schedule/workflow/worker/queue management."""

    def __init__(
        self,
        scheduler: Any,
        *,
        authorizer: Authorizer | None = None,
    ) -> None:
        self._scheduler = scheduler
        self._authorizer = authorizer or DefaultAuthorizer()

    # ------------------------------------------------------------------ #
    def _check(
        self,
        principal: Principal,
        permission: Permission,
        *,
        target_tenant: str | None = None,
    ) -> None:
        if not self._authorizer.authorize(principal, permission, target_tenant=target_tenant):
            raise AuthorizationError(principal, permission)

    async def _audit(self, action: str, target_type: str, target_id: str, *, actor: str, details: dict[str, Any] | None = None, tenant: str | None = None) -> None:
        record_append = getattr(self._scheduler.persistence, "append_audit", None)
        if record_append is None:
            return
        from taskflow._utils import new_id, utcnow
        from taskflow.persistence.models import AuditRecord

        await record_append(
            AuditRecord(
                id=new_id("aud"),
                at=utcnow(),
                actor=actor,
                action=action,
                target_type=target_type,
                target_id=target_id,
                details=dict(details or {}),
                tenant=tenant,
            )
        )

    def _shown_arguments(self, record: Any) -> tuple[list[Any], dict[str, Any]]:
        definition = self._scheduler.registry.get_or_none(record.task_name)
        return redact_arguments(definition, record.args or (), record.kwargs or {})

    def _redacted(self, page: Any) -> Any:
        """*page* with copies of its records that hide sensitive arguments."""
        items = []
        for record in page.items:
            args, kwargs = self._shown_arguments(record)
            items.append(replace(record, args=tuple(args), kwargs=kwargs))
        return replace(page, items=items)

    # -- task management (PRD 15.1) ---------------------------------------
    async def list_tasks(self, principal: Principal, **filters: Any) -> Any:
        self._check(principal, Permission.TASK_VIEW, target_tenant=filters.get("tenant"))
        return self._redacted(await self._scheduler.list_tasks(**filters))

    async def inspect_task(self, principal: Principal, invocation_id: str) -> dict[str, Any]:
        invocation = await self._scheduler.get_task(invocation_id)
        self._check(principal, Permission.TASK_VIEW, target_tenant=invocation.tenant)
        args, kwargs = self._shown_arguments(invocation)
        return {
            "id": invocation.id,
            "task_name": invocation.task_name,
            "status": invocation.status.value,
            "attempts": invocation.attempts,
            "queue": invocation.queue,
            "tenant": invocation.tenant,
            "created_at": invocation.created_at.isoformat() if invocation.created_at else None,
            # Redaction (SEC-004): sensitive arguments render as "***".
            "args": [REDACTED if a is REDACTED else repr(a) for a in args],
            "kwargs": kwargs,
            "arguments_error": invocation.arguments_error,
        }

    async def run_task(self, principal: Principal, task: Any, *args: Any, **kwargs: Any) -> Any:
        self._check(principal, Permission.TASK_RUN)
        handle = await self._scheduler.enqueue(task, *args, **kwargs)
        await self._audit("admin.task.run", "invocation", handle.id, actor=principal.name)
        return handle

    async def cancel_invocation(self, principal: Principal, invocation_id: str) -> bool:
        invocation = await self._scheduler.get_task(invocation_id)
        self._check(principal, Permission.TASK_CANCEL, target_tenant=invocation.tenant)
        result = await self._scheduler.handle_cancel(invocation_id, actor=principal.name)
        return result

    async def retry_task(self, principal: Principal, invocation_id: str) -> Any:
        invocation = await self._scheduler.get_task(invocation_id)
        self._check(principal, Permission.TASK_RETRY, target_tenant=invocation.tenant)
        return await self._scheduler.retry_task(invocation_id, actor=principal.name)

    # -- schedule management (PRD 15.2) ------------------------------------
    async def pause_schedule(self, principal: Principal, schedule_id: str) -> None:
        self._check(principal, Permission.SCHEDULE_UPDATE)
        await self._scheduler.pause_schedule(schedule_id, actor=principal.name)

    async def resume_schedule(self, principal: Principal, schedule_id: str) -> None:
        self._check(principal, Permission.SCHEDULE_UPDATE)
        await self._scheduler.resume_schedule(schedule_id, actor=principal.name)

    async def delete_schedule(self, principal: Principal, schedule_id: str) -> None:
        self._check(principal, Permission.SCHEDULE_DELETE)
        await self._scheduler.delete_schedule(schedule_id, actor=principal.name)

    async def preview_schedule(self, principal: Principal, schedule_id: str, *, occurrences: int = 5) -> list[str]:
        self._check(principal, Permission.SCHEDULE_VIEW)
        times = await self._scheduler.preview_schedule(schedule_id, occurrences=occurrences)
        return [t.isoformat() for t in times]

    async def list_schedules(self, principal: Principal, **filters: Any) -> Any:
        self._check(principal, Permission.SCHEDULE_VIEW)
        return self._redacted(await self._scheduler.list_schedules(**filters))

    # -- workflow management (PRD 15.3) ------------------------------------
    async def run_workflow(self, principal: Principal, workflow: Any, **inputs: Any) -> Any:
        self._check(principal, Permission.WORKFLOW_RUN)
        handle = await self._scheduler.run_workflow(workflow, **inputs)
        await self._audit("admin.workflow.run", "workflow", handle.id, actor=principal.name)
        return handle

    async def cancel_workflow(self, principal: Principal, workflow_id: str) -> bool:
        self._check(principal, Permission.WORKFLOW_CANCEL)
        result = await self._scheduler.cancel_workflow(workflow_id)
        await self._audit("admin.workflow.cancel", "workflow", workflow_id, actor=principal.name)
        return result

    async def retry_workflow(self, principal: Principal, workflow_id: str) -> bool:
        self._check(principal, Permission.WORKFLOW_RETRY)
        return await self._scheduler.retry_workflow(workflow_id, actor=principal.name)

    async def inspect_workflow(self, principal: Principal, workflow_id: str) -> Any:
        self._check(principal, Permission.WORKFLOW_VIEW)
        return await self._scheduler.workflow_graph(workflow_id)

    # -- worker management (PRD 15.4) ----------------------------------------
    async def list_workers(self, principal: Principal) -> Any:
        self._check(principal, Permission.WORKER_VIEW)
        return await self._scheduler.list_workers()

    # -- queue / dead-letter / events (PRD 15.5, 8.4, 7.5) --------------------
    async def list_dead_letters(self, principal: Principal, **filters: Any) -> Any:
        self._check(principal, Permission.DEAD_LETTER_VIEW)
        page = await self._scheduler.list_dead_letters(**filters)
        items = []
        for record in page.items:
            args, kwargs = self._scheduler.shown_dead_letter_arguments(record)
            items.append(
                replace(
                    record,
                    args_json=None if args is None else json.dumps(args),
                    kwargs_json=None if kwargs is None else json.dumps(kwargs),
                )
            )
        return replace(page, items=items)

    async def retry_dead_letter(
        self, principal: Principal, dead_letter_id: str, *, kwargs_override: dict[str, Any] | None = None
    ) -> Any:
        self._check(principal, Permission.DEAD_LETTER_ADMIN)
        return await self._scheduler.retry_dead_letter(
            dead_letter_id, kwargs_override=kwargs_override, actor=principal.name
        )

    async def discard_dead_letter(self, principal: Principal, dead_letter_id: str) -> bool:
        self._check(principal, Permission.DEAD_LETTER_ADMIN)
        return await self._scheduler.discard_dead_letter(dead_letter_id, actor=principal.name)

    async def emit_event(self, principal: Principal, event_type: str, payload: dict[str, Any] | None = None) -> Any:
        self._check(principal, Permission.EVENT_EMIT)
        return await self._scheduler.emit_event(event_type, payload, source=f"admin:{principal.name}")

    async def replay_events(self, principal: Principal, **criteria: Any) -> Any:
        self._check(principal, Permission.EVENT_REPLAY)
        return await self._scheduler.event_engine.replay(actor=principal.name, **criteria)

    async def diagnostics(self, principal: Principal) -> Any:
        self._check(principal, Permission.DIAGNOSE)
        return await self._scheduler.diagnostics()

    async def list_audit(self, principal: Principal, **filters: Any) -> Any:
        self._check(principal, Permission.AUDIT_VIEW)
        return await self._scheduler.list_audit(**filters)

    async def config_show(self, principal: Principal) -> dict[str, Any]:
        self._check(principal, Permission.CONFIG_VIEW)
        from dataclasses import asdict

        return asdict(self._scheduler.config)
