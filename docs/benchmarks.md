# Benchmarks

Reproducible microbenchmarks live in `tests/performance/test_benchmarks.py`
(markers: `perf`); they **record** throughput numbers rather than assert on
them (PRD 22.4: do not optimize from synthetic numbers alone). Every number
on this page is **machine-dependent** and was measured on a shared CI sandbox:
use it for regression tracking, never for capacity planning.

## Environment

| Item | Value |
|---|---|
| CPU | shared CI sandbox (2 vCPU class) |
| Python | 3.12.16 (CPython, uv-managed) for the 0.2.0 recorded run; later runs may use a different interpreter |
| OS | Linux x86_64 |
| Backend | in-memory / SQLite `:memory:`-style file per benchmark |

## Recorded results

The tables below reproduce numbers recorded in `DELIVERY.md`, the changelog
and the test output of their respective runs. They are historical snapshots,
not promises about your hardware.

### 0.2.0 delivery (2026-12-01)

| Benchmark | Throughput |
|---|---|
| Memory queue enqueue | ~133,000 msg/s |
| SQLite enqueue (WAL, transactional outbox write) | ~10,500 msg/s |
| Memory worker claim+execute+ack (trivial task) | ~4,150 tasks/s |

### 0.3.0 changes (2026-12-21)

Paired A/B measurements from the 0.3.0 changelog, same machine within a run:

| Benchmark | Before | After |
|---|---|---|
| Memory queue direct enqueue | 0.96 µs/msg | 0.24 µs/msg (~4x) |
| End-to-end enqueue (paired A-B) | — | ~20% faster |
| JSON serializer encode | — | ~245k payloads/s |
| JSON serializer decode | — | ~275k payloads/s |
| Scheduler engine, 1,000 schedules (CPU/tick) | 6.35 ms | 5.45 ms (~1.20x) |
| Worker CPU per task (paired) | — | ~9–11% lower |

The official worker throughput benchmark is poll-interval saturated and showed
no significant wall-clock change in 0.3.0; the CPU-per-task figure is the
meaningful one there.

## Scheduler tick regression check

`tests/test_scheduler_tick_regression.py` reuses the scheduler tick harness
(`tests/performance/scheduler_bench.py`, extracted from the #13 optimization)
as a pass/fail guard. It builds 1,000 schedules (400 cron across four
timezones, 300 interval, 300 one-shot), runs 3 warm-up ticks and 10 measured
ticks on a fake clock with memory backends, and asserts that the **median
process CPU time per tick stays below 250 ms**.

Why 250 ms: the 0.3.0 reference is ~5.5 ms CPU per tick, so the ceiling leaves
~45x headroom. CPU time (not wall clock) is the metric because CI hosts are
shared and heavily loaded; the ceiling only catches order-of-magnitude
regressions (accidental O(n²), a lost trigger cache, a full table scan per
fire), not scheduler noise. The test also asserts that fires were actually
dispatched, so a "fast" no-op tick cannot pass.

### Due-schedule index (SCH-011)

The engine mirrors persisted due times in a min-heap and skips the due-scan
claim while the earliest entry is in the future (the polling claim remains the
authority and runs periodically and on drift). Measured on the same harness
(1,000 schedules, memory backends, process CPU median, this sandbox):

| Scenario | Before | After |
|---|---|---|
| Idle tick (nothing due; median of 20) | 0.426 ms | 0.004 ms |
| Active tick (regression harness above) | ~3.3 ms | ~3.2 ms |

The active tick is unchanged within noise: that harness advances 60 seconds
per tick, so schedules are due every tick and the claim still runs. The win is
the common idle case, where a full due scan over the schedule table is
skipped entirely.

## Import and CLI startup (TF-NEXT-9)

`src/taskflow/__init__.py` resolves the public API lazily with PEP 562
module `__getattr__`, so `import taskflow` no longer pulls in the scheduler,
admin, app-events, authz or persistence stacks. `__version__` lives in
`taskflow._version`, which the CLI imports directly.

`tests/test_import_time_regression.py` is the pass/fail guard. It runs
`import taskflow` in a child process that measures its own `process_time`
around the import (so interpreter startup is excluded and shared-host load
does not move the number) and asserts the **median stays below 60 ms CPU**.
The ceiling is ~20x the lazy measurement and still below the eager
baseline's incremental cost, so it catches a return to eager root imports
without being flaky on CI.

Measured on this sandbox (Python 3.13.5, median CPU per child process,
before = `origin/main` 5e8d734, after = this branch):

| Command | Before | After |
|---|---|---|
| `import taskflow` | ~142 ms | ~16 ms |
| `taskflow version` | ~158 ms | ~88 ms |
| `taskflow --help` | ~175 ms | ~91 ms |

Interpretation: the eager baseline spends ~130 ms of CPU above plain
interpreter startup just importing the package root; the lazy import spends
only a few ms. Wall-clock times on this shared host are much larger and
noisy (process startup plus scheduling), so the table uses CPU time. The CLI
figures are approximate medians: after the change the CLI still imports
`argparse`, `json` and the config/exception modules it needs, so it is not
at the interpreter floor. `from taskflow import Scheduler` and other
individual names still pay their subsystem's import cost on first access,
exactly as before.

## Interpretation notes

- Enqueue numbers measure the full production path: argument serialization,
  invocation persistence, idempotency checks and outbox publication where
  configured — not a bare queue push.
- The SQLite number includes the durable invocation row + dispatch intent
  committed in one transaction; batch sizes dominate real-world throughput
  more than single-row latency.
- Worker throughput includes claim, state transitions, execution, result
  persistence and acknowledgement — a full at-least-once cycle per task.
- Real deployments are dominated by task body cost and backend latency; use
  these numbers for regression tracking, not capacity planning.
