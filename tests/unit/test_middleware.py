"""Middleware ordering, failure semantics and scoping tests."""

import pytest

from taskflow.core.context import TaskContext
from taskflow.core.task import TaskDefinition
from taskflow.middleware.manager import MiddlewareManager


class Recording:
    def __init__(self, name: str, priority: int, fail_before: bool = False, fail_after: bool = False):
        self.name = name
        self.priority = priority
        self.enabled = True
        self.fail_before = fail_before
        self.fail_after = fail_after
        self.calls: list[str] = []

    async def before_execution(self, context, definition):
        self.calls.append("before")
        if self.fail_before:
            raise RuntimeError(f"{self.name} before failed")

    async def after_execution(self, context, definition, result):
        self.calls.append("after")
        if self.fail_after:
            raise RuntimeError(f"{self.name} after failed")


def _context() -> TaskContext:
    return TaskContext(
        task_id="t1", task_name="demo", invocation_id="i1", execution_id="e1",
        attempt=1, queue="default", worker_id="w1",
    )


def _definition() -> TaskDefinition:
    async def fn(): ...

    return TaskDefinition(func=fn, name="demo")


def test_priority_ordering_is_deterministic():
    manager = MiddlewareManager()
    low = Recording("low", priority=10)
    high = Recording("high", priority=900)
    mid = Recording("mid", priority=100)
    manager.add_global(high)
    manager.add_global(low)
    manager.add_global(mid)
    chain = manager.chain_for(task_name="demo", queue="default")
    assert [mw.name for mw in chain] == ["low", "mid", "high"]


def test_registration_order_breaks_priority_ties():
    manager = MiddlewareManager()
    first = Recording("first", priority=100)
    second = Recording("second", priority=100)
    manager.add_global(first)
    manager.add_global(second)
    assert [mw.name for mw in manager.chain_for(task_name="x", queue="y")] == ["first", "second"]


async def test_critical_failure_propagates_before_execution():
    manager = MiddlewareManager()
    failing = Recording("failing", priority=1, fail_before=True)
    observer = Recording("observer", priority=2)
    manager.add_global(failing)
    manager.add_global(observer)
    with pytest.raises(RuntimeError, match="before failed"):
        await manager.run_before_execution(_context(), _definition())


async def test_best_effort_after_failure_is_swallowed():
    manager = MiddlewareManager()
    failing = Recording("failing", priority=1, fail_after=True)
    observer = Recording("observer", priority=2)
    manager.add_global(failing)
    manager.add_global(observer)
    # must not raise even though 'failing.after_execution' explodes
    await manager.run_after_execution(_context(), _definition(), result=42)


async def test_after_hooks_run_in_reverse_order():
    order: list[str] = []

    class Tracked:
        def __init__(self, name: str, priority: int):
            self.name = name
            self.priority = priority
            self.enabled = True

        async def before_execution(self, context, definition):
            order.append(f"{self.name}:before")

        async def after_execution(self, context, definition, result):
            order.append(f"{self.name}:after")

    manager = MiddlewareManager()
    manager.add_global(Tracked("a", 10))
    manager.add_global(Tracked("b", 20))
    await manager.run_before_execution(_context(), _definition())
    await manager.run_after_execution(_context(), _definition(), None)
    assert order == ["a:before", "b:before", "b:after", "a:after"]


def test_task_and_queue_scoping_merge():
    manager = MiddlewareManager()
    scoped_task = Recording("task-scoped", priority=50)
    scoped_queue = Recording("queue-scoped", priority=60)
    manager.add_for_task("demo", scoped_task)
    manager.add_for_queue("special", scoped_queue)
    chain_default = manager.chain_for(task_name="demo", queue="default")
    chain_special = manager.chain_for(task_name="demo", queue="special")
    assert scoped_queue not in chain_default
    assert scoped_queue in chain_special


def test_disabled_middleware_excluded():
    manager = MiddlewareManager()
    disabled = Recording("disabled", priority=1)
    disabled.enabled = False
    manager.add_global(disabled)
    assert len(manager.chain_for(task_name="x", queue="y")) == 0


def test_duplicate_instances_deduplicated():
    manager = MiddlewareManager()
    one = Recording("one", priority=10)
    manager.add_global(one)
    manager.add_for_task("demo", one)
    chain = manager.chain_for(task_name="demo", queue="default")
    assert chain.count(one) == 1
