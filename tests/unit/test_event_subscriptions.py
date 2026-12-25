"""Unified public event subscription API: matching, isolation, replay, wiring."""

from __future__ import annotations

import asyncio
import gc
import warnings

from tests.fixtures.helpers import fast_config

from taskflow import EventBus, Subscription, task
from taskflow.events import (
    ApplicationEventEmitted,
    SchedulerStarted,
    SchedulerStopped,
    TaskFailed,
    TaskStarted,
    TaskSucceeded,
    WorkerStarted,
    WorkflowStepStarted,
    WorkflowStepSucceeded,
)
from taskflow.scheduler.scheduler import Scheduler
from taskflow.workflow import Workflow


# --------------------------------------------------------------------- #
# Matching: exact types, wildcards, class-name globs, filters
# --------------------------------------------------------------------- #
def test_exact_type_subscription_only_receives_that_type():
    bus = EventBus()
    seen: list = []
    bus.subscribe(seen.append, TaskSucceeded)
    bus.emit(TaskSucceeded(task_name="a"))
    bus.emit(TaskFailed(task_name="b"))
    assert [event.task_name for event in seen] == ["a"]


def test_wildcard_topic_subscription():
    bus = EventBus()
    seen: list = []
    bus.subscribe(seen.append, "task.*")
    bus.emit(TaskSucceeded(task_name="a"))
    bus.emit(TaskStarted(task_name="b"))
    bus.emit(WorkerStarted(worker_id="w1"))
    assert [event.name for event in seen] == ["TaskSucceeded", "TaskStarted"]


def test_catch_all_and_class_name_glob():
    bus = EventBus()
    everything: list = []
    task_like: list = []
    bus.subscribe(everything.append, "*")
    bus.subscribe(task_like.append, "Task*")
    bus.emit(TaskSucceeded(task_name="a"))
    bus.emit(WorkerStarted(worker_id="w1"))
    assert len(everything) == 2
    assert [event.name for event in task_like] == ["TaskSucceeded"]


def test_where_filter_narrows_delivery():
    bus = EventBus()
    seen: list = []
    bus.subscribe(seen.append, "task.*", where=lambda event: event.task_name == "keep")
    bus.emit(TaskSucceeded(task_name="keep"))
    bus.emit(TaskSucceeded(task_name="drop"))
    assert [event.task_name for event in seen] == ["keep"]


def test_raising_filter_is_treated_as_no_match():
    bus = EventBus()
    seen: list = []

    def broken_filter(event):
        raise RuntimeError("filter exploded")

    bus.subscribe(seen.append, "task.*", where=broken_filter)
    bus.emit(TaskSucceeded(task_name="a"))
    assert seen == []


# --------------------------------------------------------------------- #
# Sync and async listeners
# --------------------------------------------------------------------- #
async def test_async_listener_runs_and_is_drained():
    bus = EventBus()
    seen: list = []

    async def handler(event):
        await asyncio.sleep(0)
        seen.append(event.task_name)

    bus.subscribe(handler, "task.*")
    bus.emit(TaskSucceeded(task_name="a"))
    await bus.drain(timeout=2)
    assert seen == ["a"]


async def test_emit_and_wait_awaits_async_listeners():
    bus = EventBus()
    seen: list = []

    async def handler(event):
        await asyncio.sleep(0.01)
        seen.append("done")

    bus.subscribe(handler)
    await bus.emit_and_wait(TaskSucceeded(task_name="a"), timeout=2)
    assert seen == ["done"]


def test_async_listener_without_running_loop_never_raises():
    bus = EventBus()

    async def handler(event):  # pragma: no cover - never awaited
        await asyncio.sleep(0)

    bus.subscribe(handler)
    bus.emit(TaskSucceeded(task_name="a"))  # no loop: dropped, not raised


def test_async_listener_without_running_loop_is_dropped_cleanly(caplog):
    """Nothing runs, the log says so, and no coroutine is left un-awaited."""
    bus = EventBus()
    ran: list = []

    async def handler(event):  # pragma: no cover - never awaited
        ran.append(event)

    bus.subscribe(handler)
    bus.subscribe(ran.append)
    event = TaskSucceeded(task_name="a")
    gc.collect()  # what earlier tests left behind must not warn below
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        bus.emit(event)
        gc.collect()
    # Collecting garbage can also report what other tests left open.
    assert [str(w.message) for w in caught if "never awaited" in str(w.message)] == []
    assert ran == [event]  # the sync listener only
    assert "dropping async handler for TaskSucceeded" in caplog.text
    assert bus.pending_count == 0


# --------------------------------------------------------------------- #
# Unsubscribe: handle call, method, bus helper, context manager
# --------------------------------------------------------------------- #
def test_subscription_handle_unsubscribe_variants():
    bus = EventBus()
    seen: list = []

    handle = bus.subscribe(seen.append)
    assert isinstance(handle, Subscription) and handle.active
    handle()
    assert not handle.active
    bus.emit(TaskSucceeded())
    assert seen == []

    handle = bus.subscribe(seen.append)
    handle.unsubscribe()
    bus.emit(TaskSucceeded())
    assert seen == []

    handle = bus.subscribe(seen.append)
    bus.unsubscribe(handle)
    bus.emit(TaskSucceeded())
    assert seen == []


def test_subscription_context_manager_unsubscribes_on_exit():
    bus = EventBus()
    seen: list = []
    with bus.subscribe(seen.append) as handle:
        bus.emit(TaskSucceeded())
        assert handle.active
    assert not handle.active
    bus.emit(TaskSucceeded())
    assert len(seen) == 1


def test_legacy_on_returns_callable_unsubscriber():
    bus = EventBus()
    seen: list = []
    unsubscribe = bus.on(TaskSucceeded, seen.append)
    bus.emit(TaskSucceeded())
    unsubscribe()
    bus.emit(TaskSucceeded())
    assert len(seen) == 1


# --------------------------------------------------------------------- #
# Exception isolation
# --------------------------------------------------------------------- #
def test_raising_sync_listener_does_not_block_others():
    bus = EventBus()
    seen: list = []

    def broken(event):
        raise RuntimeError("listener exploded")

    bus.subscribe(broken)
    bus.subscribe(seen.append)
    bus.emit(TaskSucceeded(task_name="a"))
    assert [event.task_name for event in seen] == ["a"]


async def test_raising_async_listener_does_not_block_others():
    bus = EventBus()
    seen: list = []

    async def broken(event):
        raise RuntimeError("listener exploded")

    async def healthy(event):
        seen.append(event.task_name)

    bus.subscribe(broken)
    bus.subscribe(healthy)
    bus.emit(TaskSucceeded(task_name="a"))
    await bus.drain(timeout=2)
    assert seen == ["a"]


# --------------------------------------------------------------------- #
# Bounded history / replay
# --------------------------------------------------------------------- #
def test_history_is_bounded_and_replay_can_be_limited():
    bus = EventBus(history_size=3)
    for index in range(5):
        bus.emit(TaskSucceeded(task_name=f"t{index}"))

    assert [event.task_name for event in bus.history()] == ["t2", "t3", "t4"]

    all_seen: list = []
    bus.subscribe(all_seen.append, "task.*", replay=True)
    assert [event.task_name for event in all_seen] == ["t2", "t3", "t4"]

    last_two: list = []
    bus.subscribe(last_two.append, "task.*", replay=2)
    assert [event.task_name for event in last_two] == ["t3", "t4"]


def test_replay_respects_pattern_and_disabled_history():
    bus = EventBus(history_size=2)
    bus.emit(TaskSucceeded(task_name="a"))
    bus.emit(WorkerStarted(worker_id="w"))
    seen: list = []
    bus.subscribe(seen.append, "task.*", replay=True)
    assert [event.task_name for event in seen] == ["a"]

    disabled = EventBus(history_size=0)
    disabled.emit(TaskSucceeded(task_name="a"))
    replayed: list = []
    disabled.subscribe(replayed.append, replay=True)
    assert replayed == [] and disabled.history() == []


# --------------------------------------------------------------------- #
# Scheduler lifecycle + application-event bridge
# --------------------------------------------------------------------- #
async def test_scheduler_start_and_stop_events():
    scheduler = Scheduler(config=fast_config(builtin_worker=False))
    started: list = []
    stopped: list = []
    scheduler.subscribe(started.append, SchedulerStarted)
    scheduler.subscribe(stopped.append, SchedulerStopped)
    await scheduler.start()
    await scheduler.stop(grace=2.0)
    assert len(started) == 1 and started[0].scheduler_id == scheduler.scheduler_id
    assert len(stopped) == 1 and stopped[0].scheduler_id == scheduler.scheduler_id


async def test_replay_delivers_scheduler_started_to_late_subscriber(memory_sandbox):
    seen: list = []
    memory_sandbox.scheduler.subscribe(seen.append, SchedulerStarted, replay=True)
    assert len(seen) == 1


async def test_application_event_bridge(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    seen: list = []
    scheduler.subscribe(seen.append, ApplicationEventEmitted)
    event = await scheduler.emit_event("customer.created", {"id": 1}, tenant="acme")
    assert len(seen) == 1
    assert seen[0].event_type == "customer.created"
    assert seen[0].event_id == event.event_id
    assert seen[0].payload == {"id": 1}
    assert seen[0].tenant == "acme"


# --------------------------------------------------------------------- #
# Integration with a real Scheduler/Worker run
# --------------------------------------------------------------------- #
async def test_real_scheduler_run_emits_task_events(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    seen: list = []
    scheduler.subscribe(seen.append, "task.*")

    handle = await scheduler.enqueue(_registered_task(scheduler), 4)
    assert await handle.result(timeout=10) == 8
    await _until(lambda: any(isinstance(event, TaskSucceeded) for event in seen))

    names = {event.name for event in seen}
    assert {"TaskEnqueued", "TaskStarted", "TaskSucceeded"} <= names
    started = [event for event in seen if isinstance(event, TaskStarted)]
    succeeded = [event for event in seen if isinstance(event, TaskSucceeded)]
    assert started and started[0].invocation_id == handle.id
    assert succeeded and succeeded[0].invocation_id == handle.id


async def test_bad_listener_does_not_break_task_execution(memory_sandbox):
    scheduler = memory_sandbox.scheduler
    healthy: list = []

    def broken(event):
        raise RuntimeError("listener exploded")

    async def async_broken(event):
        raise RuntimeError("async listener exploded")

    scheduler.subscribe(broken, "task.*")
    scheduler.subscribe(async_broken, "task.*")
    scheduler.subscribe(healthy.append, "task.*")

    handle = await scheduler.enqueue(_registered_task(scheduler), 3)
    assert await handle.result(timeout=10) == 6
    await _until(lambda: any(isinstance(event, TaskSucceeded) for event in healthy))


async def test_workflow_step_events(memory_sandbox):
    scheduler = memory_sandbox.scheduler

    @task(name="evt.wf.first")
    async def first(n: int) -> int:
        return n + 1

    @task(name="evt.wf.second")
    async def second(n: int) -> int:
        return n * 2

    scheduler.register(first)
    scheduler.register(second)

    seen: list = []
    scheduler.subscribe(seen.append, "workflow.step.*")
    handle = await scheduler.run_workflow(
        Workflow(name="evt-flow", steps=[first, second]), n=3
    )
    await _wait_workflow(memory_sandbox, handle)

    started = [event for event in seen if isinstance(event, WorkflowStepStarted)]
    succeeded = [event for event in seen if isinstance(event, WorkflowStepSucceeded)]
    assert {event.step_name for event in started} == {"first", "second"}
    assert {event.step_name for event in succeeded} == {"first", "second"}
    assert all(event.workflow_id == handle.id for event in seen)


# --------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------- #
def _registered_task(scheduler):
    @task(name="evt.work")
    async def work(n: int) -> int:
        return n * 2

    if scheduler.registry.get_or_none("evt.work") is None:
        scheduler.register(work)
    return "evt.work"


async def _wait_workflow(sandbox, handle, timeout: float = 15.0):
    async def terminal() -> bool:
        status = await handle.status()
        return status is not None and status.get("status") in (
            "completed",
            "failed",
            "cancelled",
        )

    await sandbox.wait_for(terminal, timeout=timeout)
    return await handle.status()


async def _until(predicate, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not met")
        await asyncio.sleep(0.005)
