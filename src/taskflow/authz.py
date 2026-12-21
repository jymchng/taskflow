"""Role-based access control for administrative operations (PRD 17.2).

Enforcement is centralized in :class:`taskflow.admin.AdminAPI`: every
management operation declares the permission it requires, and the configured
:class:`Authorizer` decides whether the acting principal may proceed.

Model:

* :class:`Permission` — a single grantable capability (``task.retry``,
  ``schedule.update``, ``worker.drain``, ...).
* :class:`Role` — a named permission set. Built-ins follow PRD 17.2:
  administrator, operator, developer, viewer, tenant administrator,
  tenant operator. Custom roles are plain permission frozensets.
* :class:`Principal` — who acts: a name, an optional tenant scope, and the
  role(s) held.
* :class:`DefaultAuthorizer` — role→permission matrix with tenant scoping:
  tenant-scoped principals only exercise their permissions against records of
  their own tenant (SEC-002), and management operations without authorization
  are denied by default (``allow_anonymous=False``).

An application that needs a different policy passes any object implementing
the :class:`Authorizer` protocol to ``AdminAPI(authorizer=...)`` — RBAC is a
pluggable policy, not a hard-coded table.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Protocol, runtime_checkable

__all__ = [
    "AuthorizationError",
    "Authorizer",
    "DefaultAuthorizer",
    "Permission",
    "Principal",
    "Role",
]


class Permission(str, Enum):
    """Grantable management capabilities."""

    # Task management
    TASK_VIEW = "task.view"
    TASK_RUN = "task.run"
    TASK_CANCEL = "task.cancel"
    TASK_RETRY = "task.retry"
    # Schedule management
    SCHEDULE_VIEW = "schedule.view"
    SCHEDULE_CREATE = "schedule.create"
    SCHEDULE_UPDATE = "schedule.update"
    SCHEDULE_DELETE = "schedule.delete"
    # Workflow management
    WORKFLOW_VIEW = "workflow.view"
    WORKFLOW_RUN = "workflow.run"
    WORKFLOW_CANCEL = "workflow.cancel"
    WORKFLOW_RETRY = "workflow.retry"
    # Worker / queue management
    WORKER_VIEW = "worker.view"
    WORKER_ADMIN = "worker.admin"
    QUEUE_VIEW = "queue.view"
    QUEUE_ADMIN = "queue.admin"
    # Dead letters & events
    DEAD_LETTER_VIEW = "dead_letter.view"
    DEAD_LETTER_ADMIN = "dead_letter.admin"
    EVENT_EMIT = "event.emit"
    EVENT_REPLAY = "event.replay"
    # Observability & audit
    DIAGNOSE = "diagnose"
    AUDIT_VIEW = "audit.view"
    CONFIG_VIEW = "config.view"


class Role(str, Enum):
    """Built-in roles (PRD 17.2). Custom roles are frozensets of permissions."""

    ADMINISTRATOR = "administrator"
    OPERATOR = "operator"
    DEVELOPER = "developer"
    VIEWER = "viewer"
    TENANT_ADMINISTRATOR = "tenant_administrator"
    TENANT_OPERATOR = "tenant_operator"


_VIEW_PERMISSIONS = frozenset(
    {
        Permission.TASK_VIEW,
        Permission.SCHEDULE_VIEW,
        Permission.WORKFLOW_VIEW,
        Permission.WORKER_VIEW,
        Permission.QUEUE_VIEW,
        Permission.DEAD_LETTER_VIEW,
        Permission.AUDIT_VIEW,
        Permission.CONFIG_VIEW,
    }
)

_OPERATOR_PERMISSIONS = _VIEW_PERMISSIONS | frozenset(
    {
        Permission.TASK_RUN,
        Permission.TASK_CANCEL,
        Permission.TASK_RETRY,
        Permission.SCHEDULE_UPDATE,
        Permission.WORKFLOW_RUN,
        Permission.WORKFLOW_CANCEL,
        Permission.WORKFLOW_RETRY,
        Permission.WORKER_ADMIN,
        Permission.DEAD_LETTER_ADMIN,
        Permission.EVENT_EMIT,
        Permission.EVENT_REPLAY,
        Permission.DIAGNOSE,
        Permission.QUEUE_ADMIN,
    }
)

_DEVELOPER_PERMISSIONS = _VIEW_PERMISSIONS | frozenset(
    {
        Permission.TASK_RUN,
        Permission.WORKFLOW_RUN,
        Permission.EVENT_EMIT,
        Permission.SCHEDULE_CREATE,
        Permission.DIAGNOSE,
    }
)

_TENANT_OPERATOR_PERMISSIONS = _VIEW_PERMISSIONS | frozenset(
    {
        Permission.TASK_RUN,
        Permission.TASK_CANCEL,
        Permission.TASK_RETRY,
        Permission.WORKFLOW_RUN,
        Permission.WORKFLOW_CANCEL,
        Permission.DEAD_LETTER_ADMIN,
        Permission.EVENT_EMIT,
        Permission.DIAGNOSE,
    }
)

_ROLE_MATRIX: dict[Role, frozenset[Permission]] = {
    Role.ADMINISTRATOR: frozenset(Permission),
    Role.OPERATOR: _OPERATOR_PERMISSIONS,
    Role.DEVELOPER: _DEVELOPER_PERMISSIONS,
    Role.VIEWER: _VIEW_PERMISSIONS,
    Role.TENANT_ADMINISTRATOR: frozenset(Permission),
    Role.TENANT_OPERATOR: _TENANT_OPERATOR_PERMISSIONS,
}


@dataclass(frozen=True, slots=True)
class Principal:
    """The acting identity for an administrative operation."""

    name: str
    roles: tuple[Role | str, ...] = ()
    permissions: frozenset[Permission] = field(default_factory=frozenset)
    # Tenant scope: a non-None tenant restricts every permission to records
    # of that tenant (SEC-002).
    tenant: str | None = None

    def is_anonymous(self) -> bool:
        return not self.roles and not self.permissions


@runtime_checkable
class Authorizer(Protocol):
    """Pluggable authorization policy."""

    def authorize(
        self,
        principal: Principal,
        permission: Permission,
        *,
        target_tenant: str | None = None,
    ) -> bool:
        """Whether *principal* may exercise *permission* on a record of
        ``target_tenant`` (``None`` = tenant-unscoped record)."""
        ...


class AuthorizationError(PermissionError):
    """The principal is not allowed to perform the operation."""

    def __init__(self, principal: Principal, permission: Permission) -> None:
        super().__init__(
            f"principal {principal.name!r} is not authorized for {permission.value}"
            + (f" in tenant {principal.tenant!r}" if principal.tenant else "")
        )
        self.principal = principal
        self.permission = permission


class DefaultAuthorizer:
    """Role-matrix authorizer with tenant scoping; denies anonymous access by default."""

    def __init__(
        self,
        *,
        custom_roles: dict[str, frozenset[Permission]] | None = None,
        allow_anonymous: bool = False,
    ) -> None:
        self._roles: dict[str, frozenset[Permission]] = {
            role.value: permissions for role, permissions in _ROLE_MATRIX.items()
        }
        for name, permissions in (custom_roles or {}).items():
            self._roles[name] = frozenset(permissions)
        self._allow_anonymous = allow_anonymous

    def role_permissions(self, role: str | Role) -> frozenset[Permission]:
        return self._roles.get(role.value if isinstance(role, Role) else role, frozenset())

    def authorize(
        self,
        principal: Principal,
        permission: Permission,
        *,
        target_tenant: str | None = None,
    ) -> bool:
        if principal.is_anonymous():
            return self._allow_anonymous
        held: set[Permission] = set(principal.permissions)
        for role in principal.roles:
            held |= self.role_permissions(role)
        if permission not in held:
            return False
        # Tenant-scoped principals cannot touch other tenants' records; they
        # also cannot touch tenant-unscoped (global) records.
        if principal.tenant is not None and target_tenant != principal.tenant:
            return False
        return True
