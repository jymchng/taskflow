"""Middleware protocol and execution-order guarantees.

Two hook categories with deliberately different failure semantics
(see docs/architecture/guarantees.md):

* *Critical* hooks (``before_enqueue``, ``before_execution``) run inside the
  lifecycle path. A raised exception fails the task safely **before** any
  business logic or acknowledgement happens.
* *Best-effort* hooks (``after_execution``, ``on_failure``, ``on_retry``,
  ``on_timeout``) run after the decisive step. Their exceptions are logged
  and swallowed so they can never corrupt task lifecycle state or prevent
  acknowledgements.

Ordering is deterministic: middlewares are sorted by ``(priority,
registration order)``; lower priority runs first. The same order applies
forward on the way in; ``after_execution`` and ``on_failure`` run in
*reverse* order (stack semantics), mirroring how request middleware behaves
in web frameworks.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from taskflow.core.context import TaskContext
    from taskflow.core.invocation import TaskInvocation
    from taskflow.core.task import TaskDefinition

__all__ = ["Middleware"]


@runtime_checkable
class Middleware(Protocol):
    """Lifecycle interceptor.

    Implement any subset of the hooks; missing hooks are no-ops. Classes
    decorated with ``@middleware(priority=..., enabled=...)`` carry the same
    attributes as instance attributes.
    """

    priority: int
    enabled: bool

    async def before_enqueue(self, invocation: TaskInvocation, definition: TaskDefinition) -> None:
        """Called before an invocation message is handed to the queue."""

    async def before_execution(self, context: TaskContext, definition: TaskDefinition) -> None:
        """Called after a claim, before business logic runs."""

    async def after_execution(self, context: TaskContext, definition: TaskDefinition, result: Any) -> None:
        """Called after successful execution, before acknowledgement."""

    async def on_failure(self, context: TaskContext, definition: TaskDefinition, exception: BaseException) -> None:
        """Called when an attempt failed (will or will not be retried)."""

    async def on_retry(self, context: TaskContext, definition: TaskDefinition, exception: BaseException, delay: float) -> None:
        """Called when a failure was accepted for retry after *delay* seconds."""

    async def on_timeout(self, context: TaskContext, definition: TaskDefinition) -> None:
        """Called when the attempt exceeded its deadline."""
