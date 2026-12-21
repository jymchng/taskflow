"""Signal handling helpers.

Signals are only installed when running in the main thread of a Unix process
with a running event loop; on other platforms (or threads) callers must
trigger ``request_stop`` themselves. No hidden background threads are started.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import threading
from collections.abc import Callable

__all__ = ["install_signal_handlers"]


def install_signal_handlers(request_stop: Callable[[], None]) -> list[int]:
    """Install SIGINT/SIGTERM handlers calling *request_stop*.

    Returns the list of signals actually installed (empty when not possible).
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return []
    if threading.current_thread() is not threading.main_thread():
        return []
    installed: list[int] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, ValueError, OSError):
            loop.add_signal_handler(sig, request_stop)
            installed.append(sig)
    return installed
