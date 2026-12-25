"""Task handles: the caller-side view of an invocation."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Generator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from taskflow.core.states import TaskState
from taskflow.exceptions import TaskCancelledError, TaskExecutionError, TaskTimeoutError

if TYPE_CHECKING:
    from datetime import datetime

__all__ = ["HandleOperations", "TaskHandle"]

#: States ``wait`` returns from: no further progress is expected.
_SETTLED = frozenset(
    {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED, TaskState.TIMED_OUT}
)


class HandleOperations(Protocol):
    """Operations the scheduler provides to back a ``TaskHandle``.

    Defined here so ``core`` does not depend on the scheduler module.
    """

    async def handle_status(self, invocation_id: str) -> TaskState: ...
    async def handle_result(self, invocation_id: str, timeout: float | None) -> Any: ...
    async def handle_wait(self, invocation_id: str, timeout: float | None) -> TaskState: ...
    async def handle_cancel(self, invocation_id: str) -> bool: ...
    async def handle_info(self, invocation_id: str) -> dict[str, Any] | None: ...


@dataclass(eq=False)
class TaskHandle:
    """Handle to a dispatched or scheduled task invocation.

    Obtain handles from ``scheduler.enqueue`` / ``enqueue_at`` /
    ``schedule_once`` or reattach to an existing invocation with
    ``scheduler.task_handle(task_id)``.
    """

    id: str
    _ops: HandleOperations

    def __repr__(self) -> str:  # pragma: no cover - cosmetic
        return f"TaskHandle(id={self.id!r})"

    def __await__(self) -> Generator[Any, None, Any]:
        """Awaiting a handle returns its result: ``value = await handle``.

        Equivalent to ``await handle.result()``; failures re-raise exactly as
        ``result()`` does.
        """
        return self.result().__await__()

    async def status(self) -> TaskState:
        """Current lifecycle state of the invocation."""
        return await self._ops.handle_status(self.id)

    async def info(self) -> dict[str, Any] | None:
        """Full invocation record (as a plain dict), or ``None`` if unknown."""
        return await self._ops.handle_info(self.id)

    async def wait(self, *, timeout: float | None = None) -> TaskState:
        """Wait until the invocation reaches a terminal state.

        Returns the terminal state; raises ``TimeoutError`` when *timeout*
        elapses first.
        """
        import asyncio

        if timeout is None:
            return await self._ops.handle_wait(self.id, None)
        return await asyncio.wait_for(self._ops.handle_wait(self.id, None), timeout=timeout)

    async def result(self, *, timeout: float | None = None) -> Any:
        """Wait for completion and return the task's return value.

        Re-raises the task's exception on failure (reconstructed as
        :class:`TaskExecutionError` when the original class is unavailable),
        :class:`TaskCancelledError` on cancellation and ``TimeoutError`` when
        *timeout* elapses before completion.
        """
        import asyncio

        coro = self._ops.handle_result(self.id, timeout)
        if timeout is None:
            return await coro
        with contextlib.suppress(asyncio.TimeoutError):
            return await asyncio.wait_for(coro, timeout=timeout)
        raise TimeoutError(f"result for task {self.id} not available within {timeout}s")

    async def cancel(self) -> bool:
        """Request cancellation.

        Returns ``True`` when the invocation was moved to ``CANCELLED`` before
        it started, or when it runs in this process and was asked to stop. It
        then ends as ``CANCELLED`` unless the task ignores the request; use
        :meth:`wait` to see how it ended. Returns ``False``, and changes
        nothing, when it runs in another process, is just finishing or has
        already finished.
        """
        return await self._ops.handle_cancel(self.id)

    # Convenience -------------------------------------------------------
    async def done(self) -> bool:
        """``True`` once the invocation is settled (no further progress).

        Settled means succeeded, failed, timed out or cancelled - the same
        states :meth:`wait` returns from.
        """
        return (await self.status()) in _SETTLED

    async def map(self, fn: Callable[[Any], Any]) -> Any:
        """Await the result and return ``fn(result)``.

        One-line post-processing without a temporary variable::

            row_count = await handle.map(len)
        """
        return fn(await self.result())

    async def succeeded(self) -> bool:
        return (await self.status()) is TaskState.SUCCEEDED

    async def failure(self) -> BaseException | None:
        """The failure exception for a failed invocation, else ``None``."""
        try:
            await self.result()
        except (TaskExecutionError, TaskCancelledError, TaskTimeoutError) as exc:
            return exc
        return None

    async def scheduled_time(self) -> datetime | None:
        info = await self.info()
        if info is None:
            return None
        return info.get("scheduled_at")
