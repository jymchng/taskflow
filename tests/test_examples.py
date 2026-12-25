"""The scripts in ``examples/`` and the first example of each introduction run."""

from __future__ import annotations

import asyncio
import importlib
import re
from pathlib import Path

import pytest

from taskflow import Worker

ROOT = Path(__file__).resolve().parents[1]

# Module and what its output must contain. No example is judged by its speed.
SCRIPTS = {
    "basic.basic": ["'sent': True", "retry result: recovered"],
    "scheduling.scheduling": ["once result: 1", "interval completed after"],
    "workflows.workflows": ["workflow status: completed", "send_confirmation: succeeded"],
    "custom_backend.minimal_queue": ["custom-queue result: ran on a custom queue"],
    "advanced.advanced_features": [
        "handler saw: ['welcome for 42']",
        "breaker state: open",
        "('parse_bad_payload', 'poison')",
        "saga status: failed | compensated: True",
        "after event: completed",
        "map status: completed",
    ],
}


@pytest.fixture(autouse=True)
def _examples_importable(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))  # examples/ is not installed


@pytest.mark.parametrize("name", SCRIPTS)
async def test_example_script_runs(name, capsys):
    await importlib.import_module(f"examples.{name}").main()
    out = capsys.readouterr().out
    for expected in SCRIPTS[name]:
        assert expected in out


async def test_distributed_example_runs_with_a_separate_worker(tmp_path, monkeypatch, capsys):
    app = importlib.import_module("examples.distributed.app")
    monkeypatch.setattr(app, "DB_PATH", tmp_path / "distributed.sqlite3")
    executed_by = app.build_scheduler()
    executed_by.register_module("examples.distributed.tasks")
    await executed_by.start()
    worker = Worker(scheduler=executed_by, queues=("default", "reports"))
    await worker.start()
    try:
        await app.main()
    finally:
        await worker.stop()
        await executed_by.stop()
    out = capsys.readouterr().out
    assert "{'report_id': 42, 'rows': 420}" in out
    assert "{'order_id': 7, 'charged': True}" in out
    assert worker.counts["succeeded"] == 2  # the application only enqueues


async def test_custom_queue_example_returns_none_when_nothing_arrives():
    queue = importlib.import_module("examples.custom_backend.minimal_queue").MinimalFifoQueue()
    async with asyncio.timeout(30):
        assert await queue.dequeue(queues=("default",), timeout=0.2) is None


@pytest.mark.parametrize(
    ("page", "expected"),
    [
        ("README.md", "{'user_id': 123, 'sent': True}"),
        ("docs/getting_started.md", "Hello, world!"),
    ],
)
def test_first_documented_example_runs_as_written(page, expected, capsys):
    text = (ROOT / page).read_text(encoding="utf-8")
    match = re.search(r"^```python\n(.*?)^```$", text, re.M | re.S)
    assert match is not None
    exec(compile(match[1], page, "exec"), {"__name__": "__main__"})
    assert expected in capsys.readouterr().out
