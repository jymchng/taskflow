"""Channels use blocking stdlib I/O; it must never run on the event loop."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest

from taskflow.notifications import (
    DiscordNotifier,
    EmailNotifier,
    Notification,
    NotificationService,
    Notifier,
    TelegramNotifier,
)

# Far above scheduling noise on a busy machine; a stall lasts at least this long.
BLOCK = 2.0


def _discord(work: Callable[[], None]) -> Notifier:
    def transport(*_: Any) -> tuple[int, str]:
        work()
        return 204, ""

    return DiscordNotifier("https://discord.test/hook", transport=transport)


def _telegram(work: Callable[[], None]) -> Notifier:
    def transport(*_: Any) -> tuple[int, str]:
        work()
        return 200, '{"ok": true}'

    return TelegramNotifier("token", "chat", transport=transport)


def _email(work: Callable[[], None]) -> Notifier:
    class Smtp:
        def __init__(self, *_: Any, **__: Any) -> None:
            work()

        def send_message(self, message: Any) -> None: ...

        def quit(self) -> None: ...

    return EmailNotifier(
        host="smtp.test", sender="a@test", recipients=["b@test"], starttls=False, smtp_factory=Smtp
    )


CHANNELS = pytest.mark.parametrize("build", [_discord, _telegram, _email])


@contextlib.asynccontextmanager
async def _longest_stall() -> AsyncIterator[list[float]]:
    gaps = [0.0]

    async def tick() -> None:
        while True:
            before = time.monotonic()
            await asyncio.sleep(0.01)
            gaps[0] = max(gaps[0], time.monotonic() - before)

    ticker = asyncio.create_task(tick())
    await asyncio.sleep(0)
    try:
        yield gaps
        await asyncio.sleep(0.02)
    finally:
        ticker.cancel()


def _message() -> Notification:
    return Notification(title="t", body="b", event="TaskFailed")


@CHANNELS
async def test_slow_channel_does_not_stall_the_event_loop(build) -> None:
    async with _longest_stall() as stall:
        result = await build(lambda: time.sleep(BLOCK)).send(_message())
    assert result.ok
    assert stall[0] < BLOCK / 2


@CHANNELS
async def test_attempt_timeout_bounds_a_hanging_channel(build) -> None:
    service = NotificationService(
        {"channel": build(lambda: time.sleep(BLOCK))}, max_attempts=1, attempt_timeout=0.1
    )
    started = time.monotonic()
    (result,) = await service.send(_message(), channels=["channel"])
    assert time.monotonic() - started < BLOCK / 2
    assert not result.ok and "timed out" in (result.error or "")


async def test_hanging_channel_leaves_shared_threads_free() -> None:
    """Sync tasks and SQLite use the loop's default pool; an outage must not fill it."""
    notifier = _discord(lambda: time.sleep(BLOCK))
    sends = [asyncio.create_task(notifier.send(_message())) for _ in range(40)]
    await asyncio.sleep(0.05)
    started = time.monotonic()
    await asyncio.to_thread(lambda: None)
    assert time.monotonic() - started < BLOCK / 2
    for send in sends:
        send.cancel()
    await asyncio.gather(*sends, return_exceptions=True)
