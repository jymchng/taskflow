"""A persistence backend without ``fenced_transitions`` keeps working."""

import dataclasses
import logging

from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, task
from taskflow.backends.memory import MemoryPersistence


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
