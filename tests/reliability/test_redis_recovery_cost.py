"""Redis: recovery runs every few seconds, so finished tasks must not slow it down."""

from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import fake_redis_client, live_redis_client

from taskflow.backends import redis as redis_backend
from taskflow.backends.redis import RedisPersistence
from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import ExecutionStatus, TaskState
from taskflow.persistence.models import ExecutionRecord

NOW = datetime.now(tz=UTC)


@pytest.fixture(params=["redis", pytest.param("redis-live", marks=pytest.mark.redis)])
async def persistence(request, monkeypatch):
    monkeypatch.setattr(redis_backend, "_RECOVERY_SCAN_COUNT", 20, raising=False)
    if request.param == "redis":
        yield RedisPersistence(client=fake_redis_client())
        return
    async with live_redis_client() as (client, prefix):
        yield RedisPersistence(client=client, prefix=prefix)


async def add(persistence, name: str, status: TaskState, *, expired: bool = True) -> None:
    """Store an invocation whose only attempt is still marked running."""
    await persistence.save_invocation(
        TaskInvocation(id=f"inv-{name}", task_name="t", queue="q", status=status, created_at=NOW)
    )
    lease = timedelta(seconds=-5 if expired else 60)
    await persistence.start_execution(
        ExecutionRecord(
            id=f"exe-{name}",
            invocation_id=f"inv-{name}",
            attempt=1,
            worker_id="w",
            started_at=NOW,
            fence=1,
            lease_expires_at=NOW + lease,
        )
    )


async def add_finished(persistence, count: int) -> None:
    for index in range(count):
        await add(persistence, f"done-{index}", TaskState.SUCCEEDED)
        await persistence.complete_execution(
            f"exe-done-{index}", fence=1, status=ExecutionStatus.SUCCEEDED
        )


async def recover(persistence) -> list[str]:
    lost = await persistence.requeue_expired_claims(now=NOW, lease_seconds=0)
    return sorted(record.id for record in lost)


def count_commands(client, monkeypatch) -> list[str]:
    """Collects the name of every command sent, pipelined ones included."""
    sent: list[str] = []
    execute, pipeline = client.execute_command, client.pipeline

    async def counted_execute(*args, **kwargs):
        sent.append(args[0])
        return await execute(*args, **kwargs)

    def counted_pipeline(*args, **kwargs):
        pipe = pipeline(*args, **kwargs)
        run = pipe.execute

        async def counted_run(*a, **k):
            sent.extend(command[0][0] for command in pipe.command_stack)
            return await run(*a, **k)

        pipe.execute = counted_run
        return pipe

    monkeypatch.setattr(client, "execute_command", counted_execute)
    monkeypatch.setattr(client, "pipeline", counted_pipeline)
    return sent


async def test_recovery_does_not_read_every_finished_execution(persistence, monkeypatch):
    await add_finished(persistence, 100)
    await add(persistence, "alive", TaskState.RUNNING, expired=False)
    sent = count_commands(persistence.client, monkeypatch)

    assert await recover(persistence) == []

    # One scan step reads about 20 of the 300 keys (a hash bucket more or less).
    assert len(sent) < 50, f"{len(sent)} commands"


@pytest.mark.parametrize("status", [TaskState.CLAIMED, TaskState.RUNNING, TaskState.RETRYING])
async def test_unfinished_invocation_is_recovered_by_the_first_call(persistence, status):
    await add_finished(persistence, 100)
    await add(persistence, "crashed", status)
    await add(persistence, "alive", status, expired=False)

    assert await recover(persistence) == ["exe-crashed"]

    attempt = (await persistence.get_execution_history("inv-crashed")).items[0]
    assert attempt.status is ExecutionStatus.LOST
    invocation = await persistence.get_invocation("inv-crashed")
    # The next message restarts a RETRYING invocation; recovery leaves it alone.
    requeued = status is not TaskState.RETRYING
    assert invocation.status is (TaskState.QUEUED if requeued else status)


async def test_attempt_of_a_finished_invocation_is_found_by_later_calls(persistence):
    """Its worker died after the result was stored, before the attempt was closed."""
    await add_finished(persistence, 100)
    await add(persistence, "unclosed", TaskState.SUCCEEDED)

    lost: list[str] = []
    for _ in range(400):
        lost += await recover(persistence)
        if lost:
            break

    assert lost == ["exe-unclosed"]
    assert (await persistence.get_invocation("inv-unclosed")).status is TaskState.SUCCEEDED
