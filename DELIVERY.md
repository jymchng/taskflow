# taskflow 0.2.0 — Final Delivery Report

Date: 2026-12-01 · Reference environment: Linux, CPython 3.12.16, SQLite
3.53.1, Redis client 7.4.0 + fakeredis (Lua via lupa), psycopg 3, croniter
installed. Every number below was produced by commands executed in this
environment; nothing is extrapolated.

Scope: the **Advanced Features and Platform Enhancement** PRD, implemented on
top of the 0.1.0 base framework. Phase 0 reconnaissance (mandatory before
changes) is documented in `docs/phase0-report.md`; every acceptance criterion
carries an explicit status in `docs/acceptance.md`; architectural decisions
are recorded in ADRs 0007–0010.

## 1. Verification summary (all commands executed)

| Gate | Result |
|---|---|
| Test suite | **359 passed** (unit + contract + integration + reliability + performance) in ~30 s |
| mypy (strict-ish config, 96 source files) | `Success: no issues found in 96 source files` |
| ruff (E/F/W/I/UP/B/SIM/RUF) | `All checks passed!` |
| Decorator convention | keyword-only factories; bare `@task` raises `TypeError` (dedicated tests) |
| Contract suites | memory + SQLite run the full persistence contract, incl. the v2 record types |
| Examples | `basic`, `scheduling`, `workflows`, `advanced` — all execute successfully |
| Benchmarks (recorded, not asserted) | memory enqueue ≈133k msg/s · SQLite enqueue ≈10.5k msg/s · memory worker ≈4.1k tasks/s (`docs/benchmarks.md`) |

## 2. What 0.2.0 adds (by PRD phase)

**Phase 1 — Scheduling reliability**
- `Clock` protocol with `SystemClock`/`FakeClock`; engine honors an injected
  clock (SCH-010).
- Interval `jitter` + wall-clock `align_to`; `CompositeTrigger` (OR/AND with
  documented semantics, exclusion lists); `EventTrigger` schedules.
- Schedule **revision numbers**; stale advancements discarded after concurrent
  modification (SCH-005, contract-tested against the claim→update→release race).
- Overlap policies `allow/forbid/queue/coalesce/replace` enforced by the
  engine through the persisted `schedule_id` linkage (SCH-008).
- Lifecycle ops: disable/enable/clone/expire/recalculate; `preview_schedule`
  and `preview_trigger` without dispatching (SCH-009).
- Lease-based outbox dispatching: batch claims, failure recording, expired-
  claim recovery, backlog gauge (REL-002/REL-004).

**Phase 2 — Advanced execution**
- Execution profiles and resource requirements; workers advertise
  `profiles=`/`resources=`; mismatched deliveries are requeued (EXE-001/005).
- Queue-wait deadlines (`queue_wait_timeout`) → `TIMED_OUT` without execution.
- Soft timeouts (`TaskSoftTimedOut`, warning-only).
- Opt-in durable checkpoints (`context.checkpoint.save/load`, versioned,
  atomic) on all four persistence backends (EXE-004).
- `autoscaling_snapshot()` (PRD 10.3) and worker capability registry.

**Phase 3 — Distributed reliability**
- Circuit breakers (CLOSED/OPEN/HALF_OPEN, shared registry, task-declarative
  config) — ADR 0007.
- Poison-message detection via consecutive identical error signatures;
  default threshold configurable (REL-007).
- Dead-letter management: classification, payload snapshots, retry with
  modified arguments, archive/discard/export/bulk — all audited (REL-008).
- Append-only audit log on every backend; scheduler manual ops record actor.
- `scheduler.diagnostics()` (stalled tasks, unpublished outbox, unhealthy
  workers, backlogs, open breakers).

**Phase 4 — Workflow engine**
- Saga compensation: persisted plan, strictly reverse-order execution,
  per-step `compensated`/`compensation_failed` outcomes (WF-007).
- Suspension: `wait_for_event` steps park the workflow; emitting the awaited
  application event (or manual `resume_workflow`) resumes it (WF-006).
- `retry_workflow` resets failed/skipped nodes only (WF-004; exact run counts
  asserted in tests).
- Map fan-out/fan-in over collections; definition `version` recorded on every
  execution (WF-008); `workflow_graph()` serializable DAG view.

**Phase 5 — Event engine**
- Durable application event log on all four backends; `@event_handler(...)`
  decorator (parentheses mandatory); exact/prefix/glob routing; at-least-once
  dispatch with retries; dead-lettered events; exactly-once consumer
  bookkeeping (`dedup=True`); audited replay with dry-run and isolated
  destinations (EVT-001..006) — ADR 0008.

**Phase 6 — Observability & administration**
- New engine counters (misfires, overlap deferrals/skips, stale revisions);
  `diagnostics()`; extended CLI (workflow, dead-letter, diagnose, audit,
  events, config, backend capabilities, plugins, task history, schedule
  preview/clone/...); destructive commands require `--yes`.

**Phase 7 — Multi-tenancy & security**
- RBAC via `taskflow.authz` (roles, permission matrix, custom roles, tenant
  scoping) enforced at the `AdminAPI` boundary — ADR 0010 (SEC-001/002).
- Declared-sensitive argument redaction in inspection output (SEC-004);
  tenant threading through schedules, dead letters, events and audit.

**Phase 8 — Ecosystem (partial, honest)**
- `taskflow.plugins` entry-point discovery with explicit loading;
  `workflow_graph()` data layer for visualizers. The web dashboard and broker
  integrations (Kafka/SQS/PubSub/RabbitMQ) are **not implemented** in this
  release — see `docs/acceptance.md` for the full status table.

## 3. Codebase size

| Component | Lines |
|---|---|
| `src/taskflow` | 21,074 (Python) |
| `tests/` | 5,272 (Python, 359 tests) |
| docs + examples files | 53 |

## 4. Known limitations (documented, not hidden)

- Circuit breaker state is process-local (ADR 0007); distributed breaker
  state is a roadmap item behind the pluggable state core.
- Workflow continuation requires a running scheduler; coordination is
  persisted but taskflow is not a durable-execution engine (PRD 13.5 honesty,
  unchanged from 0.1.0).
- The hybrid (min-heap) scheduler optimization is not implemented; the
  polling engine remains authoritative (SCH-011 → PARTIAL).
- Redis/PostgreSQL persistence pass the protocol additions but the v2
  contract suite executes on memory + SQLite (the backends testable without
  external services in the delivery environment).
- Poison detection keys on error signatures; distinct transient errors that
  serialize identically could trip it — thresholds are configurable and the
  signature includes the exception type.

## 5. Install & verify

```bash
pip install taskflow-0.2.0.zip        # or: pip install taskflow==0.2.0
python -c "import taskflow; print(taskflow.__version__)"   # 0.2.0
pytest tests/ -q                      # 359 passed (dev extra installed)
taskflow version && taskflow --help   # CLI surface
```

Git reference: tag `v0.2.0` on the repository snapshot included in the
delivery archive.
