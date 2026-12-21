"""Executor protocol and shared helpers for running attempts."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

if TYPE_CHECKING:
    from taskflow.core.context import TaskContext
    from taskflow.core.task import TaskDefinition

__all__ = ["ExecutionOutcome", "Executor", "describe_callable", "resolve_execution_kind"]

OutcomeStatus = Literal["succeeded", "failed", "timeout", "cancelled"]


@dataclass(slots=True)
class ExecutionOutcome:
    """Result of one attempt, produced exclusively by executors."""

    status: OutcomeStatus
    result: Any = None
    exception: BaseException | None = None
    duration: float = 0.0

    @property
    def ok(self) -> bool:
        return self.status == "succeeded"


@runtime_checkable
class Executor(Protocol):
    """Invokes task callables under a specific execution strategy.

    Implementations must be async, serialize internally where required, and
    support cooperative cancellation of in-flight attempts.
    """

    name: str

    async def start(self) -> None: ...
    async def stop(self, *, grace: float | None = None) -> None: ...

    async def execute(
        self,
        definition: TaskDefinition,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        context: TaskContext,
        *,
        timeout: float | None = None,
    ) -> ExecutionOutcome: ...

    async def cancel_execution(self, execution_id: str) -> bool: ...

    @property
    def active_count(self) -> int: ...


def resolve_execution_kind(
    definition: TaskDefinition, mode: str | None = None
) -> Literal["async", "thread", "process"]:
    """Map (definition, requested mode) to a concrete execution strategy.

    ``auto`` resolves native-async callables to the event loop and everything
    else to the thread pool, so blocking sync functions never run on the
    event loop. ``process`` must be requested explicitly.
    """
    mode = mode or definition.execution_mode
    if mode == "async":
        return "async"
    if mode == "thread":
        return "thread"
    if mode == "process":
        return "process"
    return "async" if definition.is_async else "thread"


def describe_callable(fn: Callable[..., Any]) -> str:
    return f"{getattr(fn, '__module__', '?')}.{getattr(fn, '__qualname__', getattr(fn, '__name__', repr(fn)))}"
