"""The CLI on a SQLite config dispatches through that database (not memory)."""

from __future__ import annotations

import asyncio
import importlib
import json
import sqlite3
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from taskflow.backends import sqlite as sqlite_backend
from taskflow.config.settings import SchedulerConfig
from taskflow.scheduler.scheduler import Scheduler
from taskflow.workflow import Step, Workflow

# Import the modules themselves: ``taskflow.cli`` and ``taskflow.worker`` re-export functions.
cli_module = importlib.import_module("taskflow.cli.main")
shutdown_module = importlib.import_module("taskflow.worker.shutdown")

APP_MODULE = "cli_sqlite_dispatch_app"
APP_SOURCE = """
from taskflow import task
from taskflow.app_events import event_handler

calls = []


@event_handler("order.placed")
async def on_order(event):
    calls.append(event.payload)


@task(name="flaky", retries=2, retry_delay=0.01)
async def flaky():
    calls.append("flaky")
    raise RuntimeError("boom")


@task(name="fails_once")
async def fails_once():
    calls.append("fails_once")
    if len(calls) == 1:
        raise RuntimeError("first run fails")
    return "ok"
"""


class CliEnv:
    """A SQLite config file, an importable app and helpers around both."""

    def __init__(self, root: Path) -> None:
        self.database = root / "app.sqlite3"
        self.config = root / "taskflow.toml"
        self.stop_callbacks: list[Callable[[], None]] = []
        self.write_config()

    def write_config(self, **options: Any) -> None:
        lines = ["[taskflow]", 'backend = "sqlite"', f'sqlite_path = "{self.database}"']
        lines += ["tick_interval = 0.05"]
        lines += [f"{key} = {value}" for key, value in options.items()]
        self.config.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def args(self, *argv: str) -> Any:
        return cli_module._build_parser().parse_args(["--config", str(self.config), *argv])

    async def run(self, *argv: str) -> int:
        return await cli_module._run_command(self.args(*argv))

    def scalar(self, sql: str) -> Any:
        with closing(sqlite3.connect(self.database)) as conn:
            row = conn.execute(sql).fetchone()
        return row[0] if row else None

    def workflow(self, workflow_id: str) -> dict[str, Any]:
        with closing(sqlite3.connect(self.database)) as conn:
            row = conn.execute(
                "SELECT document_json FROM workflows WHERE id = ?", (workflow_id,)
            ).fetchone()
        document: dict[str, Any] = json.loads(row[0])
        return document

    async def run_until(self, condition: Callable[[], bool], *argv: str) -> bool:
        """Run a long-lived command until *condition* holds, then stop it gracefully."""
        self.stop_callbacks.clear()
        command = asyncio.create_task(self.run(*argv))
        deadline = time.monotonic() + 10.0
        reached = False
        while not reached and not command.done() and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
            reached = bool(self.stop_callbacks) and condition()
        for stop in self.stop_callbacks:
            stop()
        assert await asyncio.wait_for(command, timeout=10.0) == 0
        return reached

    async def run_worker_until_status(self, status: str) -> bool:
        return await self.run_until(
            lambda: self.scalar("SELECT status FROM invocations") == status,
            "worker",
            "start",
            "--app",
            APP_MODULE,
        )

    async def with_library_scheduler(self, action: Callable[[Scheduler], Any]) -> Any:
        """Run *action* on a correctly composed scheduler, as an application would."""
        scheduler = Scheduler(
            # Engine off: messages are enqueued directly, nothing is left in the outbox.
            config=SchedulerConfig(builtin_worker=False, engine_enabled=False),
            queue=sqlite_backend.SQLiteQueue(self.database),
            persistence=sqlite_backend.SQLitePersistence(self.database),
            results=sqlite_backend.SQLiteResultStore(self.database),
            coordination=sqlite_backend.SQLiteCoordination(self.database),
        )
        scheduler.register_module(importlib.import_module(APP_MODULE))
        await scheduler.start()
        try:
            return await action(scheduler)
        finally:
            await scheduler.stop()


@pytest.fixture
def cli_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[CliEnv]:
    (tmp_path / f"{APP_MODULE}.py").write_text(APP_SOURCE, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    env = CliEnv(tmp_path)
    # Capture the stop callbacks instead of sending signals to the test process.
    monkeypatch.setattr(shutdown_module, "install_signal_handlers", env.stop_callbacks.append)
    yield env
    sys.modules.pop(APP_MODULE, None)


@pytest.mark.parametrize("engine_enabled", ["true", "false"])
async def test_worker_retries_reach_a_terminal_state(cli_env: CliEnv, engine_enabled: str) -> None:
    cli_env.write_config(engine_enabled=engine_enabled)
    await cli_env.with_library_scheduler(lambda s: s.enqueue("flaky"))

    dead_lettered = await cli_env.run_until(
        lambda: cli_env.scalar("SELECT count(*) FROM dead_letters") == 1,
        "worker",
        "start",
        "--app",
        APP_MODULE,
    )
    assert dead_lettered, cli_env.scalar("SELECT status FROM invocations")
    assert cli_env.scalar("SELECT status FROM invocations") == "failed"
    assert sys.modules[APP_MODULE].calls == ["flaky"] * 3


@pytest.mark.parametrize("engine_enabled", ["true", "false"])
@pytest.mark.parametrize("command", ["task", "dead-letter"])
async def test_manual_retry_is_executed_by_a_later_worker(
    cli_env: CliEnv, command: str, engine_enabled: str
) -> None:
    cli_env.write_config(engine_enabled=engine_enabled)
    await cli_env.with_library_scheduler(lambda s: s.enqueue("fails_once"))
    assert await cli_env.run_worker_until_status("failed")

    table = "invocations" if command == "task" else "dead_letters"
    assert await cli_env.run(command, "retry", cli_env.scalar(f"SELECT id FROM {table}")) == 0
    assert cli_env.scalar("SELECT count(*) FROM messages") == 1

    assert await cli_env.run_worker_until_status("succeeded")


async def _fail_a_workflow(cli_env: CliEnv) -> str:
    """Run a one-step workflow whose task fails the first time; return its id."""

    async def start(scheduler: Scheduler) -> str:
        return (await scheduler.run_workflow(Workflow(steps=[Step(task="fails_once")]))).id

    workflow_id = await cli_env.with_library_scheduler(start)
    assert await cli_env.run_until(
        lambda: cli_env.workflow(workflow_id)["status"] == "failed",
        "worker",
        "start",
        "--app",
        APP_MODULE,
    )
    return workflow_id


async def test_workflow_retry_with_app_is_executed_by_a_later_worker(cli_env: CliEnv) -> None:
    workflow_id = await _fail_a_workflow(cli_env)

    assert await cli_env.run("workflow", "retry", workflow_id, "--app", APP_MODULE) == 0
    assert cli_env.scalar("SELECT count(*) FROM invocations WHERE status = 'queued'") == 1

    assert await cli_env.run_until(
        lambda: cli_env.workflow(workflow_id)["status"] == "completed",
        "worker",
        "start",
        "--app",
        APP_MODULE,
    )


async def test_workflow_retry_without_its_tasks_changes_nothing(
    cli_env: CliEnv, capsys: pytest.CaptureFixture[str]
) -> None:
    workflow_id = await _fail_a_workflow(cli_env)
    before = cli_env.workflow(workflow_id)
    capsys.readouterr()

    assert await cli_env.run("workflow", "retry", workflow_id) == 1

    assert cli_env.workflow(workflow_id) == before
    err = capsys.readouterr().err
    assert "'fails_once' is not registered" in err
    assert "--app" in err


async def test_events_replay_reaches_the_handlers_of_the_app(
    cli_env: CliEnv, capsys: pytest.CaptureFixture[str]
) -> None:
    await cli_env.with_library_scheduler(lambda s: s.emit_event("order.placed", {"id": 7}))
    sys.modules[APP_MODULE].calls.clear()
    capsys.readouterr()

    assert await cli_env.run("events", "replay", "--app", APP_MODULE, "--json") == 0

    assert json.loads(capsys.readouterr().out)["delivered"] == 1
    assert sys.modules[APP_MODULE].calls == [{"id": 7}]


async def test_scheduler_start_fires_into_the_sqlite_queue(cli_env: CliEnv) -> None:
    await cli_env.with_library_scheduler(lambda s: s.schedule_interval("fails_once", every=0.1))

    assert await cli_env.run_until(
        lambda: cli_env.scalar("SELECT count(*) FROM messages") > 0,
        "scheduler",
        "start",
        "--app",
        APP_MODULE,
    )


async def test_scheduler_components_share_the_configured_backends(cli_env: CliEnv) -> None:
    cli_env.write_config(
        queue_limits="{ reports = 2 }", global_concurrency=3, rate_wait_timeout=1.5
    )
    scheduler = await cli_module._build_scheduler(cli_module._load_config(str(cli_env.config)))
    try:
        assert scheduler.dispatcher._queue is scheduler.queue
        assert scheduler.dispatcher._persistence is scheduler.persistence
        limits = scheduler.limits
        assert limits._coordination is scheduler.coordination
        assert limits._distributed is True
        # The configured limits apply on SQLite as they do on any other backend.
        assert limits._queue_limits == {"reports": 2}
        assert limits._global_limit == 3
        assert limits._rate_wait_timeout == 1.5
    finally:
        await scheduler.stop()


async def test_command_opens_and_closes_each_connection_once(
    cli_env: CliEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[sqlite_backend._DB] = []
    closed: list[sqlite_backend._DB] = []

    class CountingDB(sqlite_backend._DB):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            opened.append(self)

        def close(self) -> None:
            closed.append(self)
            super().close()

    monkeypatch.setattr(sqlite_backend, "_DB", CountingDB)
    assert await cli_env.run("task", "list") == 0
    assert len(opened) == 4  # queue, persistence, results, coordination
    assert closed == opened


async def test_invalid_config_does_not_create_the_database(cli_env: CliEnv) -> None:
    cli_env.write_config(worker_concurrency=0)
    with pytest.raises(cli_module.ConfigurationError):
        await cli_env.run("task", "list")
    assert not cli_env.database.exists()
