"""NotificationService: retries, timeouts, dedup, log, isolation, subscription."""

from __future__ import annotations

import asyncio

from tests.notifications.fakes import FakeNotifier

from taskflow.events import EventBus, TaskFailed, WorkerStopped
from taskflow.notifications import (
    DeliveryResult,
    Notification,
    NotificationService,
    RoutingRule,
)


class ExplodingNotifier:
    name = "discord"

    async def send(self, message: Notification) -> DeliveryResult:
        raise RuntimeError("kaboom")


def _failed(invocation_id: str = "inv-1", task_name: str = "send_email") -> TaskFailed:
    return TaskFailed(
        invocation_id=invocation_id,
        task_name=task_name,
        error="boom",
        exc_type="ValueError",
        attempts=1,
        worker_id="w-1",
    )


async def test_retries_with_exponential_backoff() -> None:
    notifier = FakeNotifier("discord", failures=2)
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",)),),
        max_attempts=3,
        retry_base_delay=0.1,
        retry_max_delay=1.0,
        sleep=fake_sleep,
    )
    results = await service.notify(_failed())

    assert len(results) == 1
    assert results[0].ok is True
    assert results[0].attempts == 3
    assert sleeps == [0.1, 0.2]
    assert len(notifier.calls) == 3


async def test_backoff_is_capped() -> None:
    notifier = FakeNotifier("discord", failures=3)
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",)),),
        max_attempts=4,
        retry_base_delay=1.0,
        retry_max_delay=2.0,
        sleep=fake_sleep,
    )
    await service.notify(_failed())
    assert sleeps == [1.0, 2.0, 2.0]


async def test_attempt_timeout_is_recorded() -> None:
    notifier = FakeNotifier("discord", delay=5.0)
    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",)),),
        max_attempts=1,
        attempt_timeout=0.01,
    )
    results = await service.notify(_failed())

    assert results[0].ok is False
    assert results[0].error is not None
    assert "timed out" in results[0].error


async def test_duplicate_notification_is_suppressed() -> None:
    notifier = FakeNotifier("discord")
    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",)),),
        dedup_window=60.0,
    )
    first = await service.notify(_failed())
    second = await service.notify(_failed())

    assert first[0].ok is True
    assert first[0].deduplicated is False
    assert second[0].deduplicated is True
    assert second[0].attempts == 0
    assert len(notifier.calls) == 1


async def test_dedup_window_expires() -> None:
    now = [100.0]
    notifier = FakeNotifier("discord")
    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",)),),
        dedup_window=10.0,
        clock=lambda: now[0],
    )
    await service.notify(_failed())
    now[0] += 11.0
    second = await service.notify(_failed())

    assert second[0].deduplicated is False
    assert len(notifier.calls) == 2


async def test_delivery_log_keeps_last_n() -> None:
    notifier = FakeNotifier("discord")
    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",)),),
        log_capacity=2,
    )
    for index in range(3):
        await service.notify(_failed(invocation_id=f"inv-{index}"))

    assert len(service.delivery_log) == 2
    assert service.recent(1) == (service.delivery_log[-1],)
    assert service.recent(0) == ()


async def test_one_channel_failure_does_not_block_others() -> None:
    good = FakeNotifier("email")
    service = NotificationService(
        {"discord": ExplodingNotifier(), "email": good},
        rules=(RoutingRule(("discord", "email")),),
        max_attempts=1,
    )
    results = await service.notify(_failed())

    assert [result.ok for result in results] == [False, True]
    assert results[0].error is not None and "kaboom" in results[0].error
    assert len(good.calls) == 1


async def test_unrouted_event_produces_no_results() -> None:
    notifier = FakeNotifier("discord")
    service = NotificationService(
        {"discord": notifier}, rules=(RoutingRule(("telegram",)),)
    )
    assert await service.notify(_failed()) == []
    assert service.delivery_log == ()


async def test_explicit_channels_override_routing() -> None:
    discord = FakeNotifier("discord")
    telegram = FakeNotifier("telegram")
    service = NotificationService(
        {"discord": discord, "telegram": telegram}, rules=()
    )
    results = await service.notify(_failed(), channels=["telegram"])

    assert results[0].channel == "telegram"
    assert len(telegram.calls) == 1
    assert discord.calls == []


async def test_severity_override_changes_routing() -> None:
    telegram = FakeNotifier("telegram")
    service = NotificationService(
        {"telegram": telegram},
        rules=(RoutingRule(("telegram",), severities=("critical",)),),
    )
    assert await service.notify(_failed()) == []
    results = await service.notify(_failed(), severity="critical")
    assert results[0].ok is True


async def test_render_failure_is_isolated() -> None:
    class BadEvent:
        @property
        def name(self) -> str:
            raise RuntimeError("bad event")

    service = NotificationService({"discord": FakeNotifier("discord")})
    assert await service.notify(BadEvent()) == []


async def test_subscribe_to_event_bus_and_unsubscribe() -> None:
    bus = EventBus()
    notifier = FakeNotifier("discord")
    service = NotificationService(
        {"discord": notifier},
        rules=(RoutingRule(("discord",), events=("TaskFailed",)),),
    )
    unsubscribe = service.subscribe(bus)

    bus.emit(_failed())
    await bus.drain(timeout=2.0)
    assert len(notifier.calls) == 1

    unsubscribe()
    bus.emit(_failed(invocation_id="inv-2"))
    await bus.drain(timeout=2.0)
    assert len(notifier.calls) == 1


async def test_worker_stopped_uses_telegram_rule() -> None:
    telegram = FakeNotifier("telegram")
    service = NotificationService(
        {"telegram": telegram},
        rules=(RoutingRule(("telegram",), events=("WorkerStopped",)),),
    )
    await service.notify(WorkerStopped(worker_id="w-1"))
    assert len(telegram.calls) == 1
    assert "Worker stopped: w-1" in telegram.calls[0].title


async def test_slow_channel_is_bounded_by_timeout_not_whole_service() -> None:
    slow = FakeNotifier("discord", delay=5.0)
    fast = FakeNotifier("email")
    service = NotificationService(
        {"discord": slow, "email": fast},
        rules=(RoutingRule(("discord", "email")),),
        max_attempts=1,
        attempt_timeout=0.01,
    )
    start = asyncio.get_running_loop().time()
    results = await service.notify(_failed())
    elapsed = asyncio.get_running_loop().time() - start

    assert [result.ok for result in results] == [False, True]
    assert elapsed < 2.0
