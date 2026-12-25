"""Run a channel's blocking network calls off the event loop."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import TypeVar

__all__ = ["BlockingCalls"]

T = TypeVar("T")

_MAX_THREADS = 4


class BlockingCalls:
    """A few threads owned by one channel, started on first use.

    Channels do not use the event loop's default pool: sync tasks and the
    SQLite backend run there, and a hanging webhook could occupy all of it.
    One pool per channel also keeps a hanging channel from delaying others.
    """

    def __init__(self, channel: str) -> None:
        self._channel = channel
        self._pool: ThreadPoolExecutor | None = None

    async def run(self, call: Callable[[], T]) -> T:
        """Await *call* in a thread.

        Cancelling the caller abandons a call that already started; its own
        socket timeout ends it.
        """
        if self._pool is None:
            self._pool = ThreadPoolExecutor(
                max_workers=_MAX_THREADS, thread_name_prefix=f"taskflow-notify-{self._channel}"
            )
        return await asyncio.get_running_loop().run_in_executor(self._pool, call)
