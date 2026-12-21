"""Ergonomic helpers composed from the public taskflow API.

Thin, dependency-free wrappers around
:class:`~taskflow.scheduler.scheduler.Scheduler` and
:class:`~taskflow.core.handle.TaskHandle` for the common shapes: start a
scheduler for a block, enqueue-and-await, and fan-in over several handles.

Everything here is additive; the underlying objects keep their full API.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from taskflow.core.handle import TaskHandle
from taskflow.core.states import TaskState
from taskflow.core.task import TaskDefinition

if TYPE_CHECKING:
    from taskflow.scheduler.scheduler import Scheduler

__all__ = ["as_completed", "gather", "managed", "run_task", "wait_all"]


@asynccontextmanager
async def managed(
    scheduler: Scheduler | None = None, *, grace: float = 30.0
) -> AsyncIterator[Scheduler]:
    """Start a scheduler for the duration of an ``async with`` block.

    ``async with managed(Scheduler()) as scheduler:`` is equivalent to
    ``await scheduler.start()`` before the block and
    ``await scheduler.stop(grace=grace)`` after it - including when the block
    raises. With no argument a default ``Scheduler()`` is created::

        async with managed() as scheduler:
            handle = await scheduler.enqueue(some_task)

    ``Scheduler`` itself does not implement ``__aenter__``/``__aexit__``;
    this helper is the supported way to scope its lifecycle.
    """
    if scheduler is None:
        from taskflow.scheduler.scheduler import Scheduler as _Scheduler

        scheduler = _Scheduler()
    await scheduler.start()
    try:
        yield scheduler
    finally:
        await scheduler.stop(grace=grace)


async def run_task(
    scheduler: Scheduler,
    task: str | TaskDefinition | Callable[..., Any],
    *args: Any,
    result_timeout: float | None = None,
    **kwargs: Any,
) -> Any:
    """Enqueue *task* and return its result in one call.

    ``*args``, ``**kwargs`` and every enqueue option (``queue``, ``delay``,
    ``retries``, ...) are forwarded to
    :meth:`~taskflow.scheduler.scheduler.Scheduler.enqueue`.
    ``result_timeout`` bounds the wait for the result only::

        total = await run_task(scheduler, add, 2, 3)
    """
    handle = await scheduler.enqueue(task, *args, **kwargs)
    return await handle.result(timeout=result_timeout)


async def gather(*handles: TaskHandle, return_exceptions: bool = False) -> list[Any]:
    """Await several handles and return their results in the order given.

    Mirrors :func:`asyncio.gather`: the first failure propagates unless
    ``return_exceptions=True``, which collects exceptions in place instead.
    """
    if not handles:
        return []
    return list(
        await asyncio.gather(
            *(handle.result() for handle in handles),
            return_exceptions=return_exceptions,
        )
    )


async def as_completed(
    *handles: TaskHandle, return_exceptions: bool = False
) -> AsyncIterator[tuple[TaskHandle, Any]]:
    """Yield ``(handle, result)`` pairs as each handle settles.

    Pairs arrive in completion order, not in the order the handles were
    given. With ``return_exceptions=True`` a failed handle yields its
    exception as the value; otherwise the first failure is raised and the
    remaining waits are cancelled.
    """
    pending: dict[asyncio.Future[Any], TaskHandle] = {
        asyncio.ensure_future(handle.result()): handle for handle in handles
    }
    try:
        while pending:
            done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for future in done:
                handle = pending.pop(future)
                try:
                    yield handle, future.result()
                except Exception as exc:
                    if not return_exceptions:
                        raise
                    yield handle, exc
    finally:
        for future in pending:
            future.cancel()


async def wait_all(*handles: TaskHandle, timeout: float | None = None) -> list[TaskState]:
    """Wait for every handle to settle and return the states in order.

    Unlike :func:`gather`, failures are not raised: the terminal
    :class:`~taskflow.core.states.TaskState` of each invocation is returned.
    ``timeout`` bounds the combined wait.
    """
    if not handles:
        return []
    waiter = asyncio.gather(*(handle.wait() for handle in handles))
    if timeout is None:
        return list(await waiter)
    return list(await asyncio.wait_for(waiter, timeout=timeout))
