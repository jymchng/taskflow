"""The Python examples in ``docs/guides/scheduling.md`` run exactly as written."""

from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path
from typing import Any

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
