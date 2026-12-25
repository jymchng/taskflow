"""Records whose argument class cannot be imported: shown, never run, never lost."""

from __future__ import annotations

import importlib
import json
from datetime import UTC, datetime, timedelta

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)
from tests.fixtures import typed_args
from tests.fixtures.helpers import Sandbox, fast_config
from tests.fixtures.typed_args import WHEN, describe

from taskflow import Scheduler, task
from taskflow.core.states import TaskState
from taskflow.exceptions import TaskExecutionError

cli_module = importlib.import_module("taskflow.cli.main")

ARGS = (WHEN, [typed_args.Color.RED, (1, {typed_args.Color.RED})])
KWARGS = {"good": b"x", "bad": typed_args.Color.RED, "point": typed_args.Point(1, WHEN)}
received: list = []


@task()
async def paint(*args, **kwargs) -> str:
    received.append((args, kwargs))
    return "painted"


def build(backend: str, **options) -> Scheduler:
    module = importlib.import_module(f"taskflow.backends.{backend.lower()}")
    scheduler = Scheduler(
        config=fast_config(builtin_worker=False),
        queue=getattr(module, f"{backend}Queue")(**options),
        persistence=getattr(module, f"{backend}Persistence")(**options),
        results=getattr(module, f"{backend}ResultStore")(**options),
        coordination=getattr(module, f"{backend}Coordination")(**options),
    )
    scheduler.register(paint)
    return scheduler


@pytest.fixture(
    params=[
        "sqlite",
        "redis",
        pytest.param("redis-live", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def scheduler(request, tmp_path):
    received.clear()
    if request.param == "sqlite":
        yield build("SQLite", path=tmp_path / "db.sqlite3")
    elif request.param == "postgres":
        dsn = require_postgres()
        await reset_postgres(dsn)
        yield build("Postgres", dsn=dsn, pool_size=4)
    elif request.param == "redis":
        yield build("Redis", client=fake_redis_client())
    else:
        async with live_redis_client() as (client, prefix):
            yield build("Redis", client=client, prefix=prefix)


@pytest.fixture
def class_missing():
    """Make ``Color`` impossible to import, and return a way to bring it back."""
    with pytest.MonkeyPatch.context() as patch:
        yield lambda: patch.delattr(typed_args, "Color"), patch.undo


async def test_lists_show_unreadable_records_and_saves_keep_them(scheduler, class_missing):
    remove, restore = class_missing
    await scheduler.start()
    persistence = scheduler.persistence
    bad = await scheduler.enqueue(paint, *ARGS, **KWARGS)
    good = await scheduler.enqueue(paint, 1)
    later = datetime.now(tz=UTC) + timedelta(hours=1)
    await scheduler.schedule_once(paint, *ARGS, run_at=later, **KWARGS)
    remove()

    by_id = {item.id: item for item in (await scheduler.list_tasks()).items}
    assert len(by_id) == 3
    assert by_id[good.id].arguments_error is None
    record = by_id[bad.id]
    assert "tests.fixtures.typed_args.Color" in record.arguments_error
    assert record.args[0] == WHEN  # readable values stay readable
    assert record.kwargs["good"] == b"x"
    schedule = (await scheduler.list_schedules()).items[0]
    assert "tests.fixtures.typed_args.Color" in schedule.arguments_error

    # Rewriting both records in this process loses nothing.
    await persistence.save_invocation(record.copy_with(headers={"x": "y"}))
    await scheduler.enable_schedule(schedule.id)
    restore()
    for loaded in (await scheduler.get_task(bad.id), await persistence.get_schedule(schedule.id)):
        assert loaded.arguments_error is None
        assert describe(tuple(loaded.args)) == describe(ARGS)
        assert describe(loaded.kwargs) == describe(KWARGS)
    await scheduler.stop()


@pytest.mark.parametrize("source", ["enqueue", "schedule"])
async def test_worker_fails_the_task_and_a_retry_works_once_fixed(scheduler, class_missing, source):
    remove, restore = class_missing

    async def dead() -> bool:
        return bool((await scheduler.list_dead_letters()).items)

    await scheduler.start()
    if source == "enqueue":
        await scheduler.enqueue(paint, *ARGS, **KWARGS)
    else:
        await scheduler.schedule_interval(paint, every=0.2, max_runs=1, args=ARGS, kwargs=KWARGS)
    remove()
    async with Sandbox(scheduler=scheduler) as sandbox:
        await sandbox.wait_for(dead)
        letter = (await scheduler.list_dead_letters()).items[0]
        assert "cannot read the task arguments" in letter.error
        assert letter.exc_type == "DeserializationError"
        assert "<unreadable: " in letter.args_json
        assert json.loads(letter.kwargs_json)["good"] == "b'x'"
        invocation = await scheduler.get_task(letter.invocation_id)
        assert invocation.status is TaskState.FAILED
        with pytest.raises(TaskExecutionError, match=r"typed_args\.Color"):
            await scheduler.handle_result(letter.invocation_id, timeout=5)
        stats = await scheduler.get_queue_stats("default")
        assert (stats.ready, stats.in_flight, stats.delayed) == (0, 0, 0)
        assert received == []

        restore()
        handle = await scheduler.retry_dead_letter(letter.id)
        assert await handle.result(timeout=10) == "painted"
    assert describe(received[0]) == describe((ARGS, KWARGS))


async def test_dead_letter_retry_can_replace_the_unreadable_argument(scheduler, class_missing):
    remove, _restore = class_missing

    async def dead() -> bool:
        return bool((await scheduler.list_dead_letters()).items)

    async with Sandbox(scheduler=scheduler) as sandbox:
        await sandbox.worker.stop()
        await scheduler.enqueue(paint, color=typed_args.Color.RED, n=(1,))
        remove()
        await sandbox.worker.start()
        await sandbox.wait_for(dead)
        letter = (await scheduler.list_dead_letters()).items[0]
        handle = await scheduler.retry_dead_letter(letter.id, kwargs_override={"color": "red"})
        assert await handle.result(timeout=10) == "painted"
    assert received == [((), {"color": "red", "n": (1,)})]


async def test_cli_shows_unreadable_records(tmp_path, class_missing, capsys):
    remove, _restore = class_missing
    scheduler = build("SQLite", path=tmp_path / "app.sqlite3")
    await scheduler.start()
    handle = await scheduler.enqueue(paint, *ARGS, **KWARGS)
    await scheduler.schedule_interval(paint, every=60, args=ARGS)
    await scheduler.stop()
    config = tmp_path / "taskflow.toml"
    config.write_text(f'[taskflow]\nbackend = "sqlite"\nsqlite_path = "{tmp_path / "app.sqlite3"}"\n')
    remove()

    for command in (["task", "list"], ["schedule", "list"], ["task", "inspect", handle.id]):
        argv = ["--config", str(config), *command, "--json"]
        assert await cli_module._run_command(cli_module._build_parser().parse_args(argv)) == 0
        shown = json.loads(capsys.readouterr().out)
        entry = shown if isinstance(shown, dict) else shown[0]
        assert "tests.fixtures.typed_args.Color" in entry["arguments_error"]


async def test_untrusted_dict_with_a_type_tag_reaches_the_task_as_data(
    scheduler, monkeypatch
) -> None:
    called: list[object] = []
    monkeypatch.setattr(typed_args, "on_call", called.append, raising=False)
    body = {"__tf": "enum", "cls": "tests.fixtures.typed_args.on_call", "v": "x"}
    await scheduler.start()
    # The datetime makes Redis keep its typed copy of the arguments too.
    handle = await scheduler.enqueue(paint, body, WHEN, body=body, when=WHEN)
    record = await scheduler.persistence.get_invocation(handle.id)
    assert (record.args, record.kwargs) == ((body, WHEN), {"body": body, "when": WHEN})
    assert called == []
    await scheduler.stop()
