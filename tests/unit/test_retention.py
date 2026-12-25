"""``retention_days``: the setting, the engine's passes and what depends on them.

What each backend deletes is covered by ``tests/contract/test_contract_persistence.py``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from datetime import timedelta

import pytest
from tests.fixtures.helpers import fast_config

from taskflow import Scheduler, SchedulerConfig
from taskflow._utils import utcnow
from taskflow.backends.memory import MemoryPersistence
from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import TaskState
from taskflow.exceptions import ConfigurationError, TaskNotFoundError
from taskflow.scheduler import engine as engine_module
from taskflow.workflow import Step, Workflow


async def _save_old(persistence, invocation_id, status=TaskState.SUCCEEDED):
    old = utcnow() - timedelta(days=31)
    await persistence.save_invocation(
        TaskInvocation(
            id=invocation_id,
            task_name="t",
            status=status,
            created_at=old,
            finished_at=old,
            updated_at=old,
        )
    )


def test_the_setting_is_off_by_default_and_read_from_the_environment(monkeypatch):
    assert SchedulerConfig().retention_days is None
    monkeypatch.setenv("TASKFLOW_RETENTION_DAYS", "0.5")
    assert SchedulerConfig.from_env().retention_days == 0.5


@pytest.mark.parametrize("days", [0, -1, float("nan"), 1e9])
def test_a_senseless_number_of_days_is_refused(days):
    with pytest.raises(ConfigurationError, match="retention_days"):
        SchedulerConfig(retention_days=days).validate()


async def test_a_running_scheduler_deletes_in_batches_and_logs_the_number(monkeypatch, caplog):
    monkeypatch.setattr(engine_module, "_RETENTION_BATCH", 2)
    monkeypatch.setattr(engine_module, "_RETENTION_PAUSE", 0.0)
    persistence = MemoryPersistence()
    for number in range(5):
        await _save_old(persistence, f"inv-{number}")
    await _save_old(persistence, "waiting", TaskState.QUEUED)
    scheduler = Scheduler(
        persistence=persistence, config=fast_config(builtin_worker=False, retention_days=30)
    )
    with caplog.at_level(logging.INFO, logger="taskflow.engine"):
        await scheduler.start()
        try:
            async with asyncio.timeout(20):
                while (await scheduler.list_tasks()).total > 1:
                    await asyncio.sleep(0.01)
        finally:
            await scheduler.stop()
    assert "deleted 5 task(s) that finished more than 30 day(s) ago" in caplog.text


async def test_nothing_is_deleted_without_the_setting():
    persistence = MemoryPersistence()
    await _save_old(persistence, "old")
    scheduler = Scheduler(persistence=persistence, config=fast_config(builtin_worker=False))
    await scheduler.start()
    try:
        assert await scheduler._engine.delete_finished() == 0
        assert scheduler._engine._retention_task is None
        assert (await scheduler.get_task("old")).id == "old"
    finally:
        await scheduler.stop()


async def test_a_backend_without_the_capability_gets_a_warning(caplog):
    class Older(MemoryPersistence):
        def capabilities(self):
            return dataclasses.replace(super().capabilities(), retention=False)

    persistence = Older()
    await _save_old(persistence, "old")
    scheduler = Scheduler(
        persistence=persistence, config=fast_config(builtin_worker=False, retention_days=30)
    )
    await scheduler.start()
    try:
        assert await scheduler._engine.delete_finished() == 0
    finally:
        await scheduler.stop()
    assert "retention_days=30 has no effect: Older does not declare" in caplog.text


async def test_a_workflow_is_not_retried_without_its_finished_steps():
    scheduler = Scheduler(config=fast_config(retention_days=30))
    received = []

    async def first():
        return "value"

    async def second(value):
        received.append(value)
        raise ValueError("boom")

    scheduler.register(first, name="first")
    scheduler.register(second, name="second")
    await scheduler.start()
    try:
        handle = await scheduler.run_workflow(
            Workflow(steps=[Step(task="first"), Step(task="second")])
        )
        async with asyncio.timeout(20):
            while (document := await scheduler.get_workflow(handle.id))["status"] != "failed":
                await asyncio.sleep(0.01)
        step = document["state"]["steps"]["first"]["invocation_id"]
        # A month later.
        later = utcnow() + timedelta(days=1)
        deleted, _ = await scheduler.persistence.delete_finished_invocations(before=later)
        assert deleted == [step]  # the failed one has a dead letter
        with pytest.raises(TaskNotFoundError):
            await scheduler.get_task(step)
        with pytest.raises(ConfigurationError, match="finished step 'first' was deleted"):
            await scheduler.retry_workflow(handle.id)
        assert (await scheduler.get_workflow(handle.id))["status"] == "failed"
        assert received == ["value"]
    finally:
        await scheduler.stop()
