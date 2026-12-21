"""Tick benchmark as a regression guard (follow-up to #13 / #58).

Reuses ``tests/performance/scheduler_bench.py`` (the #13 benchmark harness) but
asserts a deliberately generous ceiling instead of only recording a number.
The metric is process CPU time per tick, not wall clock: CI hosts are shared
and heavily loaded, so wall time is noisy while CPU time stays comparable.

Reference (taskflow 0.3.0, #13): ~5.5 ms CPU per tick for 1,000 schedules with
~100 due fires. The ceiling below is ~45x that, so it only catches
order-of-magnitude regressions (accidental O(n^2), a lost cache, a per-fire
full-table scan), never scheduler noise.
"""

from __future__ import annotations

import statistics

from tests.performance.scheduler_bench import build_scheduler, measure_ticks

# Documented threshold: see docs/benchmarks.md.
TICK_CPU_MEDIAN_CEILING_SECONDS = 0.25
WARMUP_TICKS = 3
MEASURED_TICKS = 10


async def test_engine_tick_stays_within_regression_budget() -> None:
    scheduler, clock = await build_scheduler()
    engine = scheduler._engine
    assert engine is not None
    try:
        ticks_before = engine.ticks
        dispatched_before = engine.fires_dispatched
        wall, cpu = await measure_ticks(
            scheduler, clock, warmup=WARMUP_TICKS, ticks=MEASURED_TICKS
        )
        snapshot = engine.snapshot()
    finally:
        await scheduler.stop(grace=2.0)

    median_cpu = statistics.median(cpu)
    print(
        f"\n[regression] scheduler tick CPU median {median_cpu * 1000:.2f} ms "
        f"(ceiling {TICK_CPU_MEDIAN_CEILING_SECONDS * 1000:.0f} ms), "
        f"wall median {statistics.median(wall) * 1000:.2f} ms"
    )
    # The benchmark must actually have done work: a "fast" tick that dispatches
    # nothing is not a pass.
    assert engine.ticks - ticks_before == WARMUP_TICKS + MEASURED_TICKS
    assert engine.fires_dispatched - dispatched_before > 0
    assert snapshot["tick_timing_ms"]["avg"] > 0.0
    assert median_cpu < TICK_CPU_MEDIAN_CEILING_SECONDS
