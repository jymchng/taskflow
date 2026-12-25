"""A stopped ``taskflow worker start`` process ends, whatever its tasks do (#388)."""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

import taskflow
from taskflow import Scheduler
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.cli.main import _finish_process
from taskflow.config import SchedulerConfig

# As many tasks as the event loop's own thread pool has threads.
POOL_SIZE = min(32, (os.cpu_count() or 1) + 4)

APP = """
import asyncio, pathlib, time
from taskflow import task

def started(directory):
    (pathlib.Path(directory) / str(time.monotonic_ns())).touch()

@task(name="blocking")
def blocking(directory):
    started(directory)
    time.sleep(3600)

@task(name="cancellable")
async def cancellable(directory):
    started(directory)
    await asyncio.sleep(3600)

@task(name="stubborn")
async def stubborn(directory):
    started(directory)
    while True:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
"""


async def _enqueue(db: Path, name: str, directory: Path, count: int) -> None:
    scheduler = Scheduler(
        config=SchedulerConfig(builtin_worker=False, engine_enabled=False),
        queue=SQLiteQueue(db),
        persistence=SQLitePersistence(db),
        results=SQLiteResultStore(db),
        coordination=SQLiteCoordination(db),
    )
    scheduler.task(name=name)(lambda directory: None)
    await scheduler.start()
    for _ in range(count):
        await scheduler.enqueue(name, str(directory))
    await scheduler.stop(grace=0)


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGTERM")
@pytest.mark.parametrize(
    ("name", "count", "code"),
    [
        ("cancellable", 1, 0),
        ("blocking", 1, 3),
        ("blocking", POOL_SIZE, 3),
        ("stubborn", 1, 3),
    ],
)
async def test_worker_process_ends_after_draining(
    tmp_path: Path, name: str, count: int, code: int
) -> None:
    db, marks = tmp_path / "t.sqlite3", tmp_path / "started"
    marks.mkdir()
    (tmp_path / "exit_app.py").write_text(APP, encoding="utf-8")
    config = tmp_path / "taskflow.toml"
    config.write_text(
        f"""[taskflow]
backend = "sqlite"
sqlite_path = "{db}"
engine_enabled = false
builtin_worker = false
worker_concurrency = {count}
[taskflow.worker]
concurrency = {count}
drain_grace = 0.1
poll_timeout = 0.1
""",
        encoding="utf-8",
    )
    await _enqueue(db, name, marks, count)
    source = str(Path(taskflow.__file__).parents[1])
    command = [sys.executable, "-m", "taskflow.cli.main", "--config", str(config)]
    process = subprocess.Popen(
        [*command, "worker", "start", "--app", "exit_app"],
        env={**os.environ, "PYTHONPATH": os.pathsep.join([source, str(tmp_path)])},
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 60
        while len(list(marks.iterdir())) < count:
            assert process.poll() is None, process.stderr and process.stderr.read()
            assert time.monotonic() < deadline, "the tasks did not start"
            await asyncio.sleep(0.05)
        process.send_signal(signal.SIGTERM)
        # Far less than the hour that the tasks take.
        _, stderr = await asyncio.to_thread(process.communicate, timeout=60)
    finally:
        process.kill()
        process.wait()
    assert process.returncode == code, stderr
    assert (f"code of {count} task(s)" in stderr) == (code == 3), stderr
    with sqlite3.connect(db) as connection:
        statuses = [row[0] for row in connection.execute("SELECT status FROM invocations")]
        attempts = [row[0] for row in connection.execute("SELECT status FROM executions")]
    connection.close()
    assert statuses == ["queued"] * count
    assert attempts == ["abandoned"] * count


async def test_only_the_program_itself_ends_the_process(monkeypatch: pytest.MonkeyPatch) -> None:
    ended = []
    monkeypatch.setattr(os, "_exit", ended.append)
    release, running = threading.Event(), threading.Event()

    def block() -> None:
        running.set()
        release.wait()

    work = asyncio.create_task(asyncio.to_thread(block))
    while not running.is_set():
        await asyncio.sleep(0.01)
    try:
        args = argparse.Namespace(own_process=False)
        assert await _finish_process(args, Scheduler()) == 0
        assert ended == []
    finally:
        release.set()
        await work
