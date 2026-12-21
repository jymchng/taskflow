"""Integration: AdminAPI authorization, audit, redaction (PRD 15 / 17 / SEC)."""

from __future__ import annotations

import pytest

from taskflow.admin import AdminAPI
from taskflow.authz import AuthorizationError, DefaultAuthorizer, Permission, Principal, Role


@pytest.mark.integration
async def test_admin_api_denies_unauthorized_principals(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def work() -> str:
        return "ok"

    handle = await scheduler.enqueue(work)
    admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
    viewer = Principal("viewer", roles=(Role.VIEWER,))
    operator = Principal("operator", roles=(Role.OPERATOR,))

    # Viewing is fine for a viewer.
    info = await admin.inspect_task(viewer, handle.id)
    assert info["status"] == "queued"
    # Retrying is not.
    with pytest.raises(AuthorizationError):
        await admin.retry_task(viewer, handle.id)
    # But an operator may cancel.
    assert await admin.cancel_invocation(operator, handle.id) is True


@pytest.mark.integration
async def test_admin_operations_are_audited(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def failing() -> str:
        raise RuntimeError("nope")

    handle = await scheduler.enqueue(failing)
    await memory_sandbox.wait_for(_terminal(scheduler, handle.id), timeout=10)
    admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
    operator = Principal("ops-user", roles=(Role.OPERATOR,))
    await admin.retry_task(operator, handle.id)
    audit = await scheduler.list_audit(limit=50)
    entries = [r for r in audit.items if r.actor == "ops-user"]
    assert entries, "manual retry must be audited (REL-008)"
    assert all(r.action == "task.retry" for r in entries)


@pytest.mark.integration
async def test_admin_inspection_redacts_declared_sensitive_args(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task(sensitive_args=("password",))
    async def login(password: str) -> str:
        return "ok"

    handle = await scheduler.enqueue(login, password="hunter2")
    admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
    viewer = Principal("v", roles=(Role.VIEWER,))
    info = await admin.inspect_task(viewer, handle.id)
    assert info["kwargs"]["password"] == "***"


@pytest.mark.integration
async def test_tenant_scoped_principal_cannot_retry_other_tenant(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task(tenant="acme", retries=0)
    async def acme_work() -> str:
        raise RuntimeError("acme failure")

    handle = await scheduler.enqueue(acme_work)
    await sandbox_wait_failed(scheduler, handle.id)
    admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
    acme_ops = Principal("acme-ops", roles=(Role.TENANT_OPERATOR,), tenant="acme")
    globex_ops = Principal("globex-ops", roles=(Role.TENANT_OPERATOR,), tenant="globex")

    invocation = await scheduler.get_task(handle.id)
    assert invocation.tenant == "acme"
    # acme operator may retry their tenant's task
    await admin.retry_task(acme_ops, handle.id)
    with pytest.raises(AuthorizationError):
        # globex operator cannot touch acme records (SEC-002)
        await admin.retry_task(globex_ops, handle.id)


@pytest.mark.integration
async def test_diagnostics_and_audit_require_permissions(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
    # A bare principal without the diagnose/audit permissions.
    guest = Principal("guest", permissions=frozenset({Permission.TASK_VIEW}))
    operator = Principal("o", roles=(Role.OPERATOR,))
    with pytest.raises(AuthorizationError):
        await admin.diagnostics(guest)
    report = await admin.diagnostics(operator)
    assert "stalled_invocations" in report
    with pytest.raises(AuthorizationError):
        await admin.list_audit(guest)
    page = await admin.list_audit(operator)
    assert page.total >= 0


async def sandbox_wait_failed(scheduler, invocation_id: str) -> None:
    import asyncio as _asyncio

    from taskflow.core.states import TaskState

    async def predicate() -> bool:
        record = await scheduler.persistence.get_invocation(invocation_id)
        return record is not None and record.status is TaskState.FAILED

    deadline = _asyncio.get_running_loop().time() + 10
    while _asyncio.get_running_loop().time() < deadline:
        if await predicate():
            return
        await _asyncio.sleep(0.02)
    raise TimeoutError("task did not fail within the timeout")


def _terminal(scheduler, invocation_id: str):
    from taskflow.core.states import TaskState

    async def predicate() -> bool:
        invocation = await scheduler.persistence.get_invocation(invocation_id)
        return invocation is not None and invocation.status in (
            TaskState.FAILED,
            TaskState.SUCCEEDED,
            TaskState.TIMED_OUT,
        )

    return predicate
