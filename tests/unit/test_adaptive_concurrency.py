"""Adaptive worker concurrency: AIMD controller and resizable capacity gate."""

import asyncio

import pytest

from taskflow.config.settings import AdaptiveConcurrencyConfig
from taskflow.exceptions import ConfigurationError
from taskflow.worker.adaptive import AdaptiveConcurrencyController, ResizableSemaphore


def _config(**overrides) -> AdaptiveConcurrencyConfig:
    base = dict(
        enabled=True,
        min_concurrency=1,
        max_concurrency=8,
        target_latency=0.1,
        sample_window=4,
    )
    base.update(overrides)
    return AdaptiveConcurrencyConfig(**base)


def _feed(controller: AdaptiveConcurrencyController, latency: float, count: int) -> None:
    for _ in range(count):
        controller.observe(latency)


# --------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------- #
def test_config_rejects_invalid_bounds() -> None:
    with pytest.raises(ConfigurationError):
        AdaptiveConcurrencyConfig(min_concurrency=0).validate()
    with pytest.raises(ConfigurationError):
        AdaptiveConcurrencyConfig(min_concurrency=4, max_concurrency=2).validate()
    with pytest.raises(ConfigurationError):
        AdaptiveConcurrencyConfig(target_latency=0).validate()
    with pytest.raises(ConfigurationError):
        AdaptiveConcurrencyConfig(decrease_factor=1.0).validate()
    with pytest.raises(ConfigurationError):
        AdaptiveConcurrencyConfig(sample_window=1).validate()


def test_default_config_is_disabled_and_valid() -> None:
    config = AdaptiveConcurrencyConfig()
    config.validate()
    assert config.enabled is False


# --------------------------------------------------------------------- #
# Controller: grow / back off / clamp
# --------------------------------------------------------------------- #
def test_initial_limit_is_clamped_into_bounds() -> None:
    low = AdaptiveConcurrencyController(
        _config(min_concurrency=3, max_concurrency=10), initial=1
    )
    high = AdaptiveConcurrencyController(
        _config(min_concurrency=3, max_concurrency=10), initial=99
    )
    assert low.limit == 3
    assert high.limit == 10


def test_grows_while_latency_is_under_target() -> None:
    controller = AdaptiveConcurrencyController(_config(), initial=2)
    _feed(controller, 0.01, 4)
    assert controller.limit == 3
    _feed(controller, 0.01, 8)
    assert controller.limit == 5  # one step per cooldown window


def test_growth_stops_at_max() -> None:
    controller = AdaptiveConcurrencyController(_config(max_concurrency=4), initial=4)
    _feed(controller, 0.01, 40)
    assert controller.limit == 4
    assert controller.snapshot()["last_reason"] == "at_max"


def test_backs_off_when_latency_exceeds_target() -> None:
    controller = AdaptiveConcurrencyController(_config(), initial=8)
    _feed(controller, 1.0, 4)
    assert controller.limit == 4  # halved
    _feed(controller, 1.0, 4)
    assert controller.limit == 2
    _feed(controller, 1.0, 4)
    assert controller.limit == 1


def test_back_off_stops_at_min() -> None:
    controller = AdaptiveConcurrencyController(_config(min_concurrency=2), initial=2)
    _feed(controller, 1.0, 20)
    assert controller.limit == 2
    assert controller.snapshot()["last_reason"] == "latency_over_target:at_min"


def test_failure_triggers_immediate_back_off() -> None:
    controller = AdaptiveConcurrencyController(_config(), initial=8)
    assert controller.observe(0.001, failed=True) == 4
    assert controller.observe(0.001, failed=True) == 2


def test_record_error_backs_off_and_is_counted() -> None:
    controller = AdaptiveConcurrencyController(_config(), initial=8)
    assert controller.record_error("dequeue_error") == 4
    snapshot = controller.snapshot()
    assert snapshot["errors"] == 1
    assert snapshot["last_reason"] == "dequeue_error"


def test_disabled_controller_never_changes_the_limit() -> None:
    controller = AdaptiveConcurrencyController(_config(enabled=False), initial=5)
    _feed(controller, 100.0, 50)
    controller.observe(1.0, failed=True)
    controller.record_error()
    assert controller.limit == 5


def test_disabled_controller_keeps_latency_metrics() -> None:
    controller = AdaptiveConcurrencyController(_config(enabled=False), initial=3)
    for latency in (0.01, 0.02):
        controller.observe(latency)
    assert controller.snapshot()["p95_latency_ms"] == pytest.approx(20.0)


def test_snapshot_reports_p95_and_counters() -> None:
    controller = AdaptiveConcurrencyController(_config(), initial=4)
    for latency in (0.01, 0.02, 0.03, 0.04):
        controller.observe(latency)
    snapshot = controller.snapshot()
    assert snapshot["p95_latency_ms"] == pytest.approx(40.0)
    assert snapshot["increases"] == 1
    assert snapshot["decreases"] == 0


# --------------------------------------------------------------------- #
# Resizable capacity gate
# --------------------------------------------------------------------- #
async def test_semaphore_blocks_beyond_limit() -> None:
    gate = ResizableSemaphore(2)
    await gate.acquire()
    await gate.acquire()
    waiter = asyncio.create_task(gate.acquire())
    await asyncio.sleep(0)
    assert not waiter.done()
    gate.release()
    await asyncio.wait_for(waiter, 1)
    assert gate.in_use == 2
    gate.release()
    gate.release()


async def test_lowering_limit_stops_new_permits_until_drained() -> None:
    gate = ResizableSemaphore(3)
    for _ in range(3):
        await gate.acquire()
    gate.set_limit(1)
    waiter = asyncio.create_task(gate.acquire())
    await asyncio.sleep(0)
    gate.release()  # 2 still in use: above the new limit of 1
    await asyncio.sleep(0)
    assert not waiter.done()
    gate.release()  # 1 in use: exactly at the limit, still no permit
    await asyncio.sleep(0)
    assert not waiter.done()
    gate.release()  # 0 in use: the waiter may run now
    await asyncio.wait_for(waiter, 1)
    assert gate.in_use == 1
    gate.release()


async def test_raising_limit_wakes_waiters() -> None:
    gate = ResizableSemaphore(1)
    await gate.acquire()
    waiter = asyncio.create_task(gate.acquire())
    await asyncio.sleep(0)
    assert not waiter.done()
    gate.set_limit(2)
    await asyncio.wait_for(waiter, 1)
    assert gate.in_use == 2


async def test_cancelled_waiter_passes_wakeup_on() -> None:
    gate = ResizableSemaphore(1)
    await gate.acquire()
    cancelled = asyncio.create_task(gate.acquire())
    survivor = asyncio.create_task(gate.acquire())
    await asyncio.sleep(0)
    cancelled.cancel()
    gate.release()
    await asyncio.wait_for(survivor, 1)
    assert gate.in_use == 1
    gate.release()


def test_semaphore_rejects_invalid_limit_and_extra_release() -> None:
    with pytest.raises(ValueError):
        ResizableSemaphore(0)
    gate = ResizableSemaphore(1)
    with pytest.raises(RuntimeError):
        gate.release()
