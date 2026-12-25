# Roadmap and status

This is a status record, not a promise list. It summarizes what shipped and
what the repository documents as open. Nothing here carries a date or a
delivery commitment.

## How to read this

- **Delivered** means in the tree, tested and documented.
- **Open** means documented as planned, partial or not implemented in an ADR,
  in [acceptance.md](acceptance.md) or in `DELIVERY.md`.
- The acceptance matrix is the source of truth for criterion-level status; the
  changelog is the source of truth for what a release added.

## 0.1.0 — base framework

The first release established the framework the 0.2.0 work builds on:

- Core domain: central state machines, task definitions and callable
  classification, invocations, context, handles, registry.
- Decorator factories with mandatory parentheses (`@task()`, `@schedule()`,
  `@middleware()`, `@worker()`, `@on_event()`).
- Backend protocols for queue, persistence, results and coordination, with
  Memory, SQLite, Redis and PostgreSQL implementations and shared contract
  suites.
- Async/thread/process executors with timeouts and graceful periods; retry
  policies; idempotency; dead letters; worker leases, heartbeats, draining and
  at-least-once acknowledgement discipline.
- Scheduling for one-shot, interval (fixed-rate and fixed-delay), cron and
  calendar triggers, with misfire policies, atomic claims, optional leadership
  and a transactional outbox.
- Declarative workflows (DAG validation, parallel groups, conditions, failure
  propagation, cancellation, persistence), an in-process lifecycle event bus,
  concurrency and rate limits.
- Observability (structured logging, metrics with a Prometheus adapter,
  health, tracing hooks), `SecretRef` and redaction, size-limited serialization
  with allow-listed reconstruction.
- argparse CLI, typed configuration (TOML/JSON/YAML/environment), deployment
  assets, examples and documentation.

## 0.2.0 — advanced features and platform enhancement

Strictly additive over 0.1.0 (the 0.1.0 suite passes unchanged). Grouped as in
the changelog:

- **Scheduling reliability** — injectable clock, interval jitter and aligned
  grids, composite and event triggers, schedule revisions, overlap policies,
  schedule lifecycle operations, preview, lease-based outbox dispatching with
  recovery.
- **Advanced execution** — execution profiles and resource requirements,
  queue-wait deadlines, soft timeouts, durable checkpoints, worker capability
  registry and autoscaling snapshots.
- **Reliability** — circuit breakers, poison-message detection, classified
  dead-letter management (modified-args retry, archive, export, bulk), and an
  append-only audit log for manual interventions.
- **Workflows** — saga compensation, suspension and resume, failed-node retry,
  map fan-out/fan-in, recorded definition versions, serializable DAG view.
- **Application events** — a durable, routed, replayable event log with
  dead-lettering and consumer deduplication.
- **Administration and security** — RBAC-guarded `AdminAPI`, tenant scoping,
  payload redaction, diagnostics and an extended CLI.
- **Ecosystem** — `taskflow.plugins` entry-point discovery with explicit
  loading.

Criterion-level result: of 67 numbered criteria in
[acceptance.md](acceptance.md), 65 are PASS and 2 are PARTIAL (WF-009 below, and
OBS-005, queue age).
SCH-011 (the hybrid min-heap scheduler index) was recorded PARTIAL at 0.2.0
delivery and is now implemented and PASS.

## 0.3.0 — ergonomics and performance

Strictly additive over 0.2.0; the 0.2.0 suite passes unchanged. From the
changelog:

- **Ergonomics** — `taskflow.managed` (async scope for a scheduler),
  `run_task`, `gather`, `as_completed` and `wait_all`; awaitable `TaskHandle`
  with `done()` and `map()`; `TaskContext` logging and deadline/retry helpers;
  `taskflow version`, `taskflow doctor`, `taskflow config validate`, `--json`
  and documented exit codes; structured `hint`/`context` on errors and
  aggregated configuration validation; Python 3.14 and 3.15 support.
- **Performance** — measured improvements in the memory queue, JSON
  serializer, scheduler engine and worker; throughput numbers are recorded in
  [benchmarks.md](benchmarks.md) and are machine-dependent.

## 0.4.0 — web console and reliability fixes

Not strictly additive over 0.3.0; see [upgrading.md](upgrading.md). From the
changelog:

- **New** — the web console and its API, remote submission, notifications, the
  installer, container images, adaptive worker concurrency, pluggable poison
  signatures and scheduler introspection.
- **Reliability** — atomic claims, retries, dead letters and one-off runs; stale
  workers can no longer overwrite a newer result; one stored schedule per
  `@schedule()` declaration; workflow steps enqueued once.
- **Performance** — due-schedule index for idle ticks, and Redis claims that no
  longer scan the keyspace.

## Open items

### External integrations (planned)

[ADR 0006](adr/0006-external-integrations-planned.md) records that RabbitMQ,
AWS SQS, Kafka, Google Cloud Pub/Sub, Kubernetes Jobs and container execution
are **planned, not implemented**. Their designs follow the existing protocol
families, and nothing in the core assumes their existence; capability flags
keep unsupported behavior loud. A third-party backend can be built today
against the protocols and conformance suites (see
[development/custom_backend.md](development/custom_backend.md)).

### Documented gaps and partials

- **Runtime-mutable workflow steps (WF-009, PARTIAL).** Steps can be appended
  to a running workflow (`WorkflowHandle.add_step`), DAG-validated and
  persisted. Editing or removing existing steps is not supported; declarative
  graphs are preserved and inspectable.
- **Workflow visualizer UI (read-only).** The web console lists workflow
  executions and draws each one's step graph with live statuses. Starting,
  cancelling, retrying, resuming or editing a workflow from the console is
  still open; use the Python API or CLI.
- **Distributed circuit-breaker state.** Not implemented; breakers are
  process-local by design, with a pluggable state core
  ([ADR 0007](adr/0007-circuit-breakers-process-local.md)).
- **Durable workflow execution.** Workflow state is persisted, but
  continuation depends on a running scheduler. taskflow is not a
  durable-execution engine.
- **v2 contract coverage on Redis/PostgreSQL (narrowed).** The v2, queue and
  persistence contract suites now also run against PostgreSQL 16 and Redis 7
  in CI (the `contract-services` job uses service containers) and against
  `fakeredis` with Lua. What remains unverified is everything beyond a
  single-node reference setup: replication, failover, connection limits and
  managed-service behaviour. Run the suites against your own instance with
  `TASKFLOW_TEST_POSTGRES_URL` / `TASKFLOW_TEST_REDIS_URL` before production
  use.
- **Poison-signature collisions.** Detection keys on exception type plus a
  normalized message; distinct transient errors that serialize identically
  could trip it. Thresholds are configurable per task or globally.

### Documented non-goals

- Exactly-once execution. Combine at-least-once with idempotent task bodies or
  idempotency keys.
- Hard termination of arbitrary synchronous code on timeout or shutdown.
  Threads/processes are abandoned or cancelled cooperatively, as documented in
  [architecture/guarantees.md](architecture/guarantees.md).

## Compatibility commitments

- The public API listed in [api/index.md](api/index.md) follows Semantic
  Versioning; deprecations warn for one minor release.
- Persisted schemas are versioned and migrate additively.
- While the project is 0.x, minor releases may contain breaking changes; check
  the changelog and the security policy before upgrading.

## Proposing work

Open a feature request ([SUPPORT.md](../SUPPORT.md)); significant
architectural changes are expected to come with an ADR under `docs/adr/` once
accepted. There is no promised timeline for any item.
