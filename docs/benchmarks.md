# Benchmarks

Reproducible microbenchmarks live in `tests/performance/test_benchmarks.py`
(markers: `perf`); they **record** throughput numbers rather than assert on
them (PRD 22.4: do not optimize from synthetic numbers alone).

## Environment

| Item | Value |
|---|---|
| CPU | shared CI sandbox (2 vCPU class) |
| Python | 3.12.16 (CPython, uv-managed) |
| OS | Linux x86_64 |
| Backend | in-memory / SQLite `:memory:`-style file per benchmark |

## Results (2026-12-01, taskflow 0.2.0)

| Benchmark | Throughput |
|---|---|
| Memory queue enqueue | ~133,000 msg/s |
| SQLite enqueue (WAL, transactional outbox write) | ~10,500 msg/s |
| Memory worker claim+execute+ack (trivial task) | ~4,150 tasks/s |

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
