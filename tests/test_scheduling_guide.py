"""The Python examples in ``docs/guides/scheduling.md`` run exactly as written."""

from __future__ import annotations

import ast
import inspect
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from taskflow.core.states import ScheduleStatus
from taskflow.scheduler.scheduler import Scheduler

GUIDE = Path(__file__).resolve().parents[1] / "docs" / "guides" / "scheduling.md"


def _examples() -> list[tuple[int, str]]:
    """Every Python block with the line its code starts on."""
    text = GUIDE.read_text(encoding="utf-8")
    return [
        (text.count("\n", 0, match.start(1)) + 1, match[1])
        for match in re.finditer(r"^```python\n(.*?)^```$", text, re.M | re.S)
    ]


async def test_the_guide_examples_run_in_order():
    examples = _examples()
    assert examples
    # Nothing is prepared for them: what an example needs, the guide must show.
    namespace: dict[str, Any] = {"__name__": "guide"}
    try:
        for line, source in examples:
            # Blank lines first, so that a traceback names the line in the guide.
            code = compile(
                "\n" * (line - 1) + source,
                str(GUIDE),
                "exec",
                flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT,
            )
            result = eval(code, namespace)
            if inspect.isawaitable(result):
                await result
        stored = (await namespace["scheduler"].list_schedules(limit=1000)).items
    finally:
        if "scheduler" in namespace:
            await namespace["scheduler"].stop()

    intervals = [r for r in stored if r.trigger["type"] == "interval"]
    assert [r.trigger["jitter"] for r in intervals if "jitter" in r.trigger] == [30.0]
    [aligned] = [r for r in intervals if "align_to" in r.trigger]
    assert aligned.next_run_at.timestamp() % 300 == 0

    # The declarations take effect when a scheduler starts with them registered.
    scheduler = Scheduler(config={"builtin_worker": False})
    for name in ("refresh_reports", "market_digest", "provision"):
        scheduler.register(namespace[name])
    await scheduler.start()
    try:
        declared = (await scheduler.list_schedules()).items
    finally:
        await scheduler.stop()
    assert sorted((r.task_name, r.trigger["type"]) for r in declared) == [
        ("customers.provision", "event"),
        ("market.digest", "composite"),
        ("reports.refresh", "cron"),
        ("reports.refresh", "interval"),
    ]


async def test_the_guide_finds_one_shots_dropped_by_0_3_0(capsys):
    [source] = [code for _line, code in _examples() if 'status="completed"' in code]
    scheduler = Scheduler(config={"builtin_worker": False, "engine_enabled": False})
    scheduler.register(lambda: None, name="report")
    await scheduler.start()
    try:
        run_at = datetime.now(UTC) + timedelta(hours=1)
        dropped = await scheduler.schedule_once("report", run_at=run_at)
        cancelled = await scheduler.schedule_once("report", run_at=run_at)
        await scheduler.schedule_once("report", run_at=run_at)
        for record in (await scheduler.list_schedules()).items:
            if record.options["invocation_id"] == dropped.id:
                # What the engine of 0.3.0 wrote when it came too late.
                record.status = ScheduleStatus.COMPLETED
                record.last_run_at = run_at
                await scheduler.persistence.save_schedule(record)
            elif record.options["invocation_id"] == cancelled.id:
                await scheduler.cancel_schedule(record.id)
        code = compile(source, str(GUIDE), "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
        capsys.readouterr()
        await eval(code, {"scheduler": scheduler})
    finally:
        await scheduler.stop()
    assert [line.split()[0] for line in capsys.readouterr().out.splitlines()] == [dropped.id]
