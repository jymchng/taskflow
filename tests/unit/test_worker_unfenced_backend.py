"""A persistence backend without the newer transition capabilities keeps working."""

import dataclasses
import logging

import pytest
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.backends.memory import MemoryPersistence
from taskflow.exceptions import TaskExecutionError


class LegacyPersistence(MemoryPersistence):
    def capabilities(self):
        return dataclasses.replace(super().capabilities(), fenced_transitions=False)

    async def transition_invocation(self, invocation_id, **changes):
        assert "owner" not in changes, "the predicate was sent to a backend without support"
        return await super().transition_invocation(invocation_id, **changes)


async def test_unfenced_backend_runs_tasks_and_warns_once(caplog):
    scheduler = Scheduler(config=fast_config(builtin_worker=False), persistence=LegacyPersistence())

    @task(name="unfenced.ok")
    async def ok() -> str:
        return "done"

    scheduler.register(ok)
    with caplog.at_level(logging.WARNING, logger="taskflow.worker"):
        async with Sandbox(scheduler=scheduler):
            for _ in range(2):
                assert await (await scheduler.enqueue(ok)).result(timeout=5) == "done"
    warnings = [r for r in caplog.records if "fenced_transitions" in r.getMessage()]
    assert len(warnings) == 1


class NoEffectsPersistence(MemoryPersistence):
    def capabilities(self):
        return dataclasses.replace(super().capabilities(), transition_effects=False)

    async def transition_invocation(self, invocation_id, **changes):
        assert not {"headers", "dispatch", "dead_letter"} & changes.keys()
        return await super().transition_invocation(invocation_id, **changes)


async def test_backend_without_effects_retries_and_dead_letters():
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False), persistence=NoEffectsPersistence()
    )
    starts = []

    @task(name="no_effects.fails", retries=9, retry_delay=0.01, poison_threshold=3)
    async def fails() -> None:
        starts.append(1)
        raise ValueError("boom")

    scheduler.register(fails)
    async with Sandbox(scheduler=scheduler):
        with pytest.raises(TaskExecutionError):
            await (await scheduler.enqueue(fails)).result(timeout=20)
    # The count of identical failures is carried from attempt to attempt.
    assert len(starts) == 3
    [letter] = (await scheduler.list_dead_letters()).items
    assert letter.classification == "poison"
