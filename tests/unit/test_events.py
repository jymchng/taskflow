"""Event bus tests."""

import asyncio

from taskflow.events.bus import EventBus
from taskflow.events.events import TaskFailed, TaskSucceeded


def test_sync_handlers_run_in_order():
    bus = EventBus()
    calls = []
    bus.on(TaskSucceeded, lambda event: calls.append("first"))
    bus.on(TaskSucceeded, lambda event: calls.append("second"))
    bus.emit(TaskSucceeded(invocation_id="i1", task_name="t"))
    assert calls == ["first", "second"]


def test_unrelated_events_not_dispatched():
    bus = EventBus()
    calls = []
    bus.on(TaskSucceeded, lambda event: calls.append(event))
    bus.emit(TaskFailed(invocation_id="i1", task_name="t"))
    assert calls == []


async def test_async_handlers_run_and_are_isolated():
    bus = EventBus()
    calls = []

    async def handler(event):
        await asyncio.sleep(0.01)
        calls.append(event.invocation_id)

    async def broken(event):
        raise RuntimeError("handler exploded")

    bus.on(TaskSucceeded, broken)  # must not break anything
    bus.on(TaskSucceeded, handler)
    bus.emit(TaskSucceeded(invocation_id="i1", task_name="t"))
    await bus.drain(timeout=2)
    assert calls == ["i1"]


async def test_emit_and_wait_waits_for_async_handlers():
    bus = EventBus()
    calls = []

    async def handler(event):
        await asyncio.sleep(0.01)
        calls.append("done")

    bus.on(TaskSucceeded, handler)
    await bus.emit_and_wait(TaskSucceeded(invocation_id="i1", task_name="t"), timeout=2)
    assert calls == ["done"]


def test_unsubscribe():
    bus = EventBus()
    calls = []
    unsubscribe = bus.on(TaskSucceeded, lambda event: calls.append(1))
    unsubscribe()
    bus.emit(TaskSucceeded(invocation_id="i1", task_name="t"))
    assert calls == []
