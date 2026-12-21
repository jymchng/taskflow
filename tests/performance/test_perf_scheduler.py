"""Scheduler engine tick benchmark: measure, print, record (never assert claims).

Run with: pytest tests/performance/test_perf_scheduler.py -m perf -s

Builds a realistic mix of 1,000 persisted schedules (cron in several
timezones, interval, one-shot) on memory backends with an injected fake clock,
then times engine ticks with no sleeping. Numbers are environment-dependent;
each run must report before/after on the same machine. The harness lives in
``tests/performance/scheduler_bench.py`` and is also used by the tick
regression test in ``tests/test_scheduler_tick_regression.py``.
"""

from __future__ import annotations

import statistics

import pytest
from tests.performance.scheduler_bench import build_scheduler, measure_ticks

pytestmark = pytest.mark.perf


async def test_engine_tick_with_1000_schedules() -> None:
    scheduler, clock = await build_scheduler()
    engine = scheduler._engine
    assert engine is not None
    try:
        processed_before = engine.schedules_processed
        wall, _cpu = await measure_ticks(scheduler, clock)
        processed = engine.schedules_processed - processed_before
    finally:
        await scheduler.stop(grace=2.0)

    median = statistics.median(wall)
    per_tick = processed / len(wall)
    print(
        f"\n[bench] scheduler tick (1000 schedules, memory): "
        f"median {median * 1000:.2f} ms/tick, "
        f"mean {statistics.mean(wall) * 1000:.2f} ms, "
        f"p90 {sorted(wall)[int(len(wall) * 0.9)] * 1000:.2f} ms, "
        f"{per_tick / median:.0f} schedules/s (median-based)"
    )
    # Sanity floor only (machine-independent), not a performance claim.
    assert processed > 0
    assert median < 1.0
