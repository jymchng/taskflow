# Phase 0 — Repository Reconnaissance Report

**Date:** 2026-12-01
**Scope:** Inspection of the existing Taskflow repository prior to the Advanced
Features enhancement (PRD "Taskflow — Advanced Features and Platform
Enhancement").

## 1. What was found

The repository contains a complete, working base framework (version 0.1.0,
~19,800 lines of Python across 84 source modules and 31 test modules; the full
suite — 250+ tests — passes).

Verified inventory (read from source, not assumed):

| Subsystem | Location | State |
|---|---|---|
| Core domain (states, transitions, task definition, invocation, context, handle, registry) | `taskflow/core/` | Complete; central transition table enforced in core and every backend |
| Decorator factories (parentheses mandatory, keyword-only) | `taskflow/decorators.py` | Complete; structural prohibition of bare usage + dedicated tests |
| Queue abstraction with leases, fencing, capabilities, delayed delivery, priority | `taskflow/queue/`, `backends/*` | Complete |
| Persistence protocol (invocations, executions, schedules, workers, dead letters, workflows, outbox, idempotency) | `taskflow/persistence/` | Complete |
| Backends: Memory, SQLite (WAL, transactions), Redis, PostgreSQL | `taskflow/backends/` | Complete; contract suites in `tests/contract/` |
| Executions (async/thread/process executors, timeouts, graceful periods) | `taskflow/execution/` | Complete |
| Retry (fixed/linear/exponential + jitter, retry_on/non_retryable/predicate) | `taskflow/retry/` | Complete |
| Dead letters (persist, list, resolve, retry) | worker + persistence | Partial (no archive/export/audit/modified-args retry) |
| Idempotency (atomic put-if-absent with TTL) | persistence backends | Complete |
| Worker (leases, heartbeats, drain, at-least-once ack discipline, DLQ) | `taskflow/worker/` | Complete |
| Scheduling (once/interval/cron/calendar triggers, misfire policies, atomic claims, leadership coordination, transactional outbox) | `taskflow/scheduler/`, `dispatcher/` | Complete |
| Workflow (declarative steps, DAG validation, parallel groups, conditions, failure propagation, cancellation, persistence) | `taskflow/workflow/` | Partial (no saga, suspension, node retry, versioning, map) |
| Events (internal lifecycle notifications, in-process bus) | `taskflow/events/` | Partial (no application events, routing, dedup, replay) |
| Limits (task/queue/global concurrency, fixed/sliding/token-bucket rate limits) | `taskflow/limits/` | Complete |
| Observability (structured logging, metrics incl. Prometheus adapter, health, OTel-compatible tracing hooks) | `taskflow/observability/` | Mostly complete |
| Security (SecretRef, redaction, payload limits, opt-in deserialization allow-list) | `taskflow/secrets.py`, `serialization/security.py` | Mostly complete; no RBAC |
| CLI (argparse; task/queue/schedule/backend/worker/scheduler commands, `--json`) | `taskflow/cli/` | Partial (no workflow/dead-letter/diagnose/audit/config commands) |
| Config (typed, validated, env + TOML/JSON/YAML) | `taskflow/config/` | Complete |
| Docs (architecture, ADRs 1-6, guides, backends, deployment) + deploy files + examples | `docs/`, `deploy/`, `examples/` | Present |

## 2. Gap analysis against the Advanced Features PRD

### Phase 1 — Scheduling Reliability
| Requirement | Status | Work needed |
|---|---|---|
| Trigger protocol + date/interval/cron/calendar | Present | — |
| Fixed-rate vs fixed-delay | Present (tested) | — |
| Interval jitter, aligned intervals | **Missing** | Add `jitter`, `align_to` to `IntervalTrigger` |
| Composite triggers (AND/OR + exclusion) | **Missing** | New `CompositeTrigger` with documented temporal semantics |
| Event triggers (event-driven schedules) | **Missing** | New `EventTrigger` wired to the application event engine |
| Misfire policies (skip/fire_once/latest/catch-up) | Present (`fire_all` = bounded catch-up) | Alias/verify semantics |
| Schedule revisions invalidating stale state | **Missing** | Add `revision` counter, validate on claim release |
| Schedule overlap policies (allow/forbid/replace/queue/coalesce) | **Missing** | Engine-side enforcement per fire |
| Schedule lifecycle (clone/disable/expire/recalculate) | Partial (pause/resume/delete/update) | Add missing operations |
| Schedule preview without dispatching | **Missing** | `preview_schedule` / trigger previews |
| Distributed schedule claiming | Present (lease claims + leadership) | — |
| Scheduler restart recovery | Present (schedules persisted; recovery tests exist) | — |
| Transactional outbox | Present (atomic invocation+intent; dispatcher relays) | Add lease-based batch claiming + expired-claim recovery (REL-004) |
| Injectable clock | Partial (engine reads `persistence.now()`) | Add `Clock` protocol + `FakeClock`, plumb through |

### Phase 2 — Advanced Execution
| Requirement | Status | Work needed |
|---|---|---|
| Execution profiles resolved against worker capabilities | **Missing** | `execution_profile` on tasks; worker advertises profiles; routing check |
| Resource requirements + worker advertisement | **Missing** | `resources` on tasks/workers; matching at claim time |
| Deadlines: queue-wait timeout, soft vs hard timeout | Partial (hard timeout + grace) | Add queue-wait deadline, soft-timeout warning |
| Advanced cancellation | Present (cooperative, handle/schedule/workflow/worker levels) | — |
| Execution checkpoints | **Missing** | Checkpoint store on persistence backends + `TaskContext.checkpoint` |
| Worker capability matching | **Missing** | Profiles/resources matching before claim |
| Worker draining | Present | — |
| Worker heartbeats | Present | — |
| Autoscaling signals | Partial (metrics) | `autoscaling_snapshot()` API |

### Phase 3 — Distributed Reliability
| Requirement | Status | Work needed |
|---|---|---|
| Distributed concurrency limits | Present (lease sets) | — |
| Rate limiting (3 algorithms) | Present | — |
| Circuit breakers | **Missing** | New `reliability.circuit` + task-level integration |
| Idempotency | Present | — |
| Dead-letter management (inspect/retry/retry-with-args/discard/archive/export/bulk/audit) | Partial | Extend records + operations + audit trail |
| Poison message detection | **Missing** | Consecutive identical-error-signature detection in worker |
| Recovery tooling | Partial (engine recovery) | `diagnostics()` API + CLI |
| Fault-injection tests | Present (reliability suite) | Extend for new subsystems |

### Phase 4 — Workflow Engine
| Requirement | Status | Work needed |
|---|---|---|
| DAG validation, cycles | Present | — |
| Parallel execution, conditions, fan-in | Present (parallel groups, any_success) | — |
| Failure policies (fail fast / continue) | Present | — |
| Saga compensation | **Missing** | `compensation` on steps; persisted reverse-order compensation |
| Suspension (wait for event) + resume | **Missing** | Wait steps, suspended state, event-driven resume |
| Failed-node retry without re-running successes | **Missing** | `retry_workflow` resetting failed nodes |
| Workflow versioning recorded per execution | **Missing** | `version` field persisted on executions |
| Map (fan-out over collection) | **Missing** | Map step expansion |
| Dynamic workflows | Not planned for this cycle | Documented as roadmap |

### Phase 5 — Event Engine
| Requirement | Status | Work needed |
|---|---|---|
| Event registry + `@event_handler()` (parentheses mandatory) | **Missing** | Application event layer over the internal bus |
| Routing (type/prefix/attributes/tenant) | **Missing** | Route matcher |
| Delivery semantics, acks, dedup, dead-letter events | **Missing** | Persisted event log + consumer bookkeeping |
| Replay (single/range/type/dry-run, audited) | **Missing** | Replay API |
| Internal lifecycle events | Present | Bridged into the same subsystem |

### Phase 6 — Observability & Administration
| Requirement | Status | Work needed |
|---|---|---|
| Structured logging, metrics, health, tracing | Present | Add schedule-lag / queue-age / outbox-backlog metrics |
| Diagnostic APIs (stalled, expired leases, unpublished outbox, unhealthy workers, backlogs) | Partial | `diagnostics()` + CLI `diagnose` |
| Administration API with audit | Partial (facade methods) | Formal `AdminAPI` grouping + audit records |
| CLI enhancements (workflow, dead-letter, diagnose, audit, config) | Partial | Extend parser |

### Phase 7 — Multi-Tenancy & Security
| Requirement | Status | Work needed |
|---|---|---|
| Tenant field on invocations/schedules/events; tenant filters | Partial | Thread tenant through events/audit; enforce in queries |
| RBAC authorization | **Missing** | `authz` module (roles, permissions, tenant scoping) enforced by AdminAPI |
| Secret references + redaction | Present | Apply redaction to admin/inspection output |
| Audit logging (append-only) | **Missing** | `audit_log` persistence + manual-intervention wiring |
| Unsafe deserialization opt-in | Present (allow-list) | — |

### Phase 8 — Dashboard & Ecosystem
| Requirement | Status | Work needed |
|---|---|---|
| Web dashboard | **Not in this cycle** | Roadmap (ADR); JSON/CLI surface provided instead |
| Workflow visualizer data | **Missing** | `workflow_graph()` JSON + ASCII CLI rendering |
| Extension discovery (entry points) | **Missing** | Small explicit loader for `taskflow.plugins` |
| Backend integrations (Redis/Postgres) | Present | Capability matrix documented |

## 3. Compatibility assessment

The enhancement is strictly additive: existing public APIs (Scheduler,
Worker, backends, decorators, config) keep their signatures. New capabilities
are opt-in via task options, worker arguments, scheduler methods and new
modules. SQLite gains a schema migration (version 1 → 2) that is additive
(`ALTER TABLE ADD COLUMN` guarded, new tables) and runs on open. No behavior
of passing tests changes.

## 4. Implementation plan

Stream A: scheduling reliability (clock, triggers, revisions, overlap
policies, lifecycle, preview, outbox leases) → Stream B: advanced execution
(profiles, resources, deadlines, checkpoints, autoscaling) → Stream C:
reliability (circuit breakers, poison detection, dead-letter management, audit,
diagnostics) → Stream D: workflow (saga, suspension, retry, map, versioning) →
Stream E: application events (registry, routing, dedup, dead-letter, replay) →
Stream F: authz/admin/tenant/redaction/metrics/CLI → Stream G: docs (ADR 7-10,
acceptance matrix, guides) + version 0.2.0 packaging.

Each stream lands with unit/integration/reliability tests before the next
begins; the full suite must stay green throughout.
