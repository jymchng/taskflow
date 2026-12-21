"""Unit tests: circuit breakers (PRD 8.3), poison signatures (8.5), authz (17.2)."""

from __future__ import annotations

import pytest

from taskflow.authz import (
    AuthorizationError,
    DefaultAuthorizer,
    Permission,
    Principal,
    Role,
)
from taskflow.exceptions import TaskflowError
from taskflow.reliability.circuit import (
    CircuitBreaker,
    CircuitBreakerRegistry,
    CircuitOpenError,
    CircuitState,
)


class _FakeClock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


async def _run(breaker: CircuitBreaker, *, fail: bool):
    def fn() -> str:
        if fail:
            raise RuntimeError("downstream down")
        return "ok"

    return await breaker.execute(fn)


# -- circuit breaker state machine ---------------------------------------- #
async def test_opens_after_failure_threshold() -> None:
    breaker = CircuitBreaker("dep", failure_threshold=3, clock=_FakeClock())
    for _ in range(3):
        with pytest.raises(RuntimeError):
            await _run(breaker, fail=True)
    assert breaker.state is CircuitState.OPEN


async def test_open_circuit_fails_fast_without_calling() -> None:
    calls = {"n": 0}

    async def fn() -> str:
        calls["n"] += 1
        return "ok"

    breaker = CircuitBreaker("dep", failure_threshold=1, clock=_FakeClock())
    with pytest.raises(RuntimeError):
        await _run(breaker, fail=True)
    assert breaker.state is CircuitState.OPEN
    with pytest.raises(CircuitOpenError):
        await breaker.execute(fn)
    assert calls["n"] == 0  # never executed while open


async def test_half_open_after_recovery_timeout() -> None:
    clock = _FakeClock()
    breaker = CircuitBreaker("dep", failure_threshold=1, recovery_timeout=30, clock=clock)
    with pytest.raises(RuntimeError):
        await _run(breaker, fail=True)
    assert breaker.state is CircuitState.OPEN
    clock.advance(31)
    assert breaker.state is CircuitState.HALF_OPEN


async def test_half_open_successes_close_breaker() -> None:
    clock = _FakeClock()
    breaker = CircuitBreaker(
        "dep", failure_threshold=1, recovery_timeout=10, success_threshold=2, clock=clock
    )
    with pytest.raises(RuntimeError):
        await _run(breaker, fail=True)
    clock.advance(11)
    assert await _run(breaker, fail=False) == "ok"
    assert breaker.state is CircuitState.HALF_OPEN
    await _run(breaker, fail=False)
    assert breaker.state is CircuitState.CLOSED


async def test_half_open_failure_reopens() -> None:
    clock = _FakeClock()
    breaker = CircuitBreaker("dep", failure_threshold=1, recovery_timeout=10, clock=clock)
    with pytest.raises(RuntimeError):
        await _run(breaker, fail=True)
    clock.advance(11)
    with pytest.raises(RuntimeError):
        await _run(breaker, fail=True)
    assert breaker.state is CircuitState.OPEN


def test_validation() -> None:
    with pytest.raises(ValueError):
        CircuitBreaker("dep", failure_threshold=0)
    with pytest.raises(ValueError):
        CircuitBreaker("dep", recovery_timeout=0)
    with pytest.raises(ValueError):
        CircuitBreaker("dep", success_threshold=0)


def test_registry_shares_breakers_by_name() -> None:
    registry = CircuitBreakerRegistry()
    a = registry.get("downstream")
    b = registry.get("downstream")
    assert a is b
    a.record_failure()
    assert b.failure_count == 1


# -- poison signatures ------------------------------------------------------ #
def test_error_signature_is_stable_for_identical_failures() -> None:
    from taskflow.worker.worker import _error_signature

    a = _error_signature(ValueError("bad payload: 42"))
    b = _error_signature(ValueError("bad payload: 42"))
    c = _error_signature(ValueError("bad payload: 43"))
    assert a == b
    assert a != c
    assert a.startswith("ValueError:")


# -- RBAC (PRD 17.2 / SEC-001 / SEC-002) ------------------------------------- #
def test_administrator_has_all_permissions() -> None:
    authz = DefaultAuthorizer()
    principal = Principal("root", roles=(Role.ADMINISTRATOR,))
    for permission in Permission:
        assert authz.authorize(principal, permission)


def test_viewer_cannot_retry() -> None:
    authz = DefaultAuthorizer()
    viewer = Principal("viewer", roles=(Role.VIEWER,))
    assert authz.authorize(viewer, Permission.TASK_VIEW)
    assert not authz.authorize(viewer, Permission.TASK_RETRY)


def test_operator_can_administer_dead_letters_but_not_delete_schedules() -> None:
    authz = DefaultAuthorizer()
    operator = Principal("ops", roles=(Role.OPERATOR,))
    assert authz.authorize(operator, Permission.DEAD_LETTER_ADMIN)
    assert not authz.authorize(operator, Permission.SCHEDULE_DELETE)


def test_anonymous_denied_by_default() -> None:
    authz = DefaultAuthorizer()
    assert not authz.authorize(Principal("anon"), Permission.TASK_VIEW)


def test_allow_anonymous_opt_in() -> None:
    authz = DefaultAuthorizer(allow_anonymous=True)
    assert authz.authorize(Principal("anon"), Permission.TASK_VIEW)


def test_tenant_scoping_blocks_cross_tenant() -> None:
    authz = DefaultAuthorizer()
    tenant_admin = Principal("t-admin", roles=(Role.TENANT_ADMINISTRATOR,), tenant="acme")
    assert authz.authorize(tenant_admin, Permission.TASK_RETRY, target_tenant="acme")
    assert not authz.authorize(tenant_admin, Permission.TASK_RETRY, target_tenant="globex")
    # Global (unscoped) records are out of a tenant-scoped principal's reach.
    assert not authz.authorize(tenant_admin, Permission.TASK_RETRY, target_tenant=None)


def test_custom_roles() -> None:
    authz = DefaultAuthorizer(
        custom_roles={"sre": frozenset({Permission.DIAGNOSE, Permission.WORKER_ADMIN})}
    )
    sre = Principal("oncall", roles=("sre",))
    assert authz.authorize(sre, Permission.DIAGNOSE)
    assert authz.authorize(sre, Permission.WORKER_ADMIN)
    assert not authz.authorize(sre, Permission.TASK_RETRY)


def test_direct_permissions_on_principal() -> None:
    authz = DefaultAuthorizer()
    bot = Principal("ci-bot", permissions=frozenset({Permission.TASK_RUN}))
    assert authz.authorize(bot, Permission.TASK_RUN)
    assert not authz.authorize(bot, Permission.TASK_VIEW)


def test_authorization_error_message() -> None:
    viewer = Principal("viewer", roles=(Role.VIEWER,))
    with pytest.raises(AuthorizationError, match=r"task\.retry"):
        raise AuthorizationError(viewer, Permission.TASK_RETRY)


# -- event handler decorator ------------------------------------------------- #
def test_event_handler_decorator_requires_parentheses() -> None:
    from taskflow.app_events import ApplicationEvent, event_handler

    with pytest.raises(TypeError):
        event_handler()  # type: ignore[call-arg]

    @event_handler("customer.created")
    async def handler(event: ApplicationEvent) -> None: ...

    specs = handler.__taskflow_app_handlers__
    assert specs[0].event_type == "customer.created"


def test_application_event_requires_type() -> None:
    from taskflow.app_events import ApplicationEvent

    with pytest.raises(ValueError):
        ApplicationEvent(event_type="")
    event = ApplicationEvent(event_type="x", event_id="")
    assert event.event_id  # auto-generated


def test_taskflow_error_is_base() -> None:
    from taskflow.app_events import EventDeliveryError

    assert issubclass(EventDeliveryError, TaskflowError)
