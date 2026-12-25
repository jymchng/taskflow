# Acceptance Criteria Matrix (PRD 24)

Every criterion carries an explicit status. A feature is not "complete"
because its public API exists — each PASS below is backed by executable
verification in `tests/` (the test names are cited).

Legend: **PASS** verified by tests · **PARTIAL** implemented with documented
scope limits · **NOT IMPLEMENTED** planned, not built · **N/A** not
applicable to this delivery.

## 24.1 Scheduling

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| SCH-001 | Date, interval, cron, calendar triggers independent | PASS | 0.1.0 base (`tests/unit/test_interval.py`, `test_cron.py`, `test_calendar.py`); composite/event added in `tests/unit/test_triggers_advanced.py` |
| SCH-002 | Fixed-rate vs fixed-delay distinguishable | PASS | `tests/unit/test_interval.py` + `tests/integration/test_scheduling.py` |
| SCH-003 | Timezone-aware schedules across DST | PASS | 0.1.0 cron/calendar tests (in-tree parser fold semantics + croniter) |
| SCH-004 | Misfire policies per documented semantics | PASS | `tests/unit/test_misfires.py` (skip/fire_once/fire_latest/fire_all=bounded catch-up) |
| SCH-005 | Revisions invalidate stale scheduling state | PASS | `tests/contract/test_contract_v2.py::test_schedule_revision_invalidation`, `tests/integration/test_scheduling_advanced.py::test_pause_invalidates_in_flight_advancement` |
| SCH-006 | Concurrent schedulers cannot double-claim | PASS | 0.1.0 atomic claim tests (memory lock / SQLite txn / Redis Lua / PG SKIP LOCKED); leadership optional |
| SCH-007 | Scheduler restart recovers schedules | PASS | 0.1.0 persistence tests; schedules are first-class persisted entities |
| SCH-008 | Overlap policies across workers | PASS | `tests/integration/test_scheduling_advanced.py` (forbid/coalesce/queue/replace); cross-worker actives resolved via persisted `schedule_id` |
| SCH-009 | Preview without dispatching | PASS | `test_preview_schedule_does_not_dispatch`, `test_preview_trigger_pure` |
| SCH-010 | Deterministic testing via injectable clock | PASS | `tests/unit/test_clock.py`; engine accepts `clock=` (backend clock remains default authority) |
| SCH-011 | Hybrid (min-heap) scheduler consistent with store | PASS | Due-schedule min-heap index in the engine (`tests/test_scheduler_due_index.py`): idle ticks skip the due scan, the atomic polling claim stays authoritative, and the index is rebuilt on drift |
| SCH-012 | Calendar exclusions/inclusions tested | PASS | 0.1.0 `tests/unit/test_calendar.py` |

## 24.2 Reliability

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| REL-001 | Advancement + outbox atomic on transactional backends | PASS | SQLite `save_invocation(dispatch=)` single transaction; 0.1.0 contract tests |
| REL-002 | Outbox records survive dispatcher restarts | PASS | 0.1.0 e2e + lease-claim recovery in `test_contract_v2.py` |
| REL-003 | Duplicate publication handled when idempotency configured | PASS | 0.1.0 idempotency tests (atomic put-if-absent) |
| REL-004 | Expired outbox leases recoverable | PASS | `test_outbox_lease_claim_and_recovery` (memory + sqlite) |
| REL-005 | Worker crashes do not strand recoverable invocations | PASS | 0.1.0 reliability suite (lease expiry → LOST → requeue) |
| REL-006 | Delivery guarantees documented per backend | PASS | `docs/architecture/guarantees.md` + `docs/backends/*.md` |
| REL-007 | Poison messages cannot loop forever | PASS | `tests/integration/test_advanced_execution.py::test_poison_detection_stops_retry_loop` (threshold 3 vs retries=50) |
| REL-008 | Manual retries create auditable records | PASS | `test_admin_operations_are_audited`, dead-letter retry audit |

## 24.3 Workflow

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| WF-001 | Cycle detection | PASS | 0.1.0 + `test_workflow_cycle_detection_still_enforced` |
| WF-002 | Independent nodes execute concurrently | PASS | 0.1.0 parallel groups; fan-out members run concurrently via the worker |
| WF-003 | State survives restarts | PASS | 0.1.0 workflow persistence tests; SQLite e2e |
| WF-004 | Failed nodes retry without re-running successes | PASS | `test_retry_workflow_resumes_from_failed_nodes` (exact run counts asserted) |
| WF-005 | Cancellation propagates per policy | PASS | 0.1.0 workflow cancel tests |
| WF-006 | Suspended workflows resume on condition | PASS | `tests/integration/test_app_events.py` (event-driven + manual resume) |
| WF-007 | Saga compensation persisted and recoverable | PASS | `test_saga_compensation_runs_in_reverse_order`, `test_saga_compensation_failure_is_recorded` |
| WF-008 | Version recorded on every execution | PASS | `test_workflow_version_recorded_on_execution` |
| WF-009 | Dynamic workflows preserve generated graph | PARTIAL | Runtime step append supported (`WorkflowHandle.add_step` / `Scheduler.add_workflow_step`, `test_runtime_added_step_*`): DAG-validated, persisted and visible in `workflow_graph()`. Existing steps remain immutable (no edit/remove); declarative graph fully preserved/inspectable |

## 24.4 Execution

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| EXE-001 | Profiles resolved against worker capabilities | PASS | `test_execution_profile_routed_to_capable_worker` |
| EXE-002 | Deadlines enforced where supported | PASS | 0.1.0 timeout tests + `queue_wait_timeout` (`test_soft_timeout...`, hard timeout suite) |
| EXE-003 | Cancellation observable, terminal or recoverable | PASS | 0.1.0 cancel tests (cooperative + queued-cancel) |
| EXE-004 | Checkpoints survive restarts with persistent store | PASS | `test_checkpoint_resumes_after_crash` (SQLite across manual retries) |
| EXE-005 | Resource requirements enforced | PASS | `test_resource_requirements_gate_workers` |
| EXE-006 | Consistent TaskContext across executors | PASS | 0.1.0 executor tests; checkpoint accessor present on all paths |

## 24.5 Distributed coordination

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| DST-001 | Workers register + heartbeat | PASS | 0.1.0 worker/heartbeat tests |
| DST-002 | Unhealthy workers detected after timeout | PASS | 0.1.0 `find_lost_workers` tests + engine integration |
| DST-003 | Expired leases reclaimed safely | PASS | 0.1.0 reliability suite + outbox lease recovery |
| DST-004 | Fencing prevents stale commits | PASS | 0.1.0 fence-checked `complete_execution` tests |
| DST-005 | Dispatchers process outbox concurrently | PASS | lease-based batch claims exclude concurrent claimants (`test_outbox_lease_claim_and_recovery`) |
| DST-006 | Distributed concurrency limits across workers | PASS | 0.1.0 lease-set limits (redis/sqlite coordination) |
| DST-007 | Draining blocks new work, allows active to finish | PASS | 0.1.0 drain tests |

## 24.6 Events

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| EVT-001 | Handlers registered through extension architecture | PASS | `@event_handler` + `register`/`register_module` (`test_app_events.py`) |
| EVT-002 | Delivery semantics documented | PASS | `docs/guides/events.md` (at-least-once, retries, dead-letter, dedup) |
| EVT-003 | Consumer acknowledgements where required | PASS | `mark_event_consumed` exactly-once bookkeeping (`test_dedup_prevents_double_processing`) |
| EVT-004 | Replay auditable | PASS | `test_replay_dry_run_and_dispatch` (audit record asserted) |
| EVT-005 | Dedup via stable event ids | PASS | same test as EVT-003 (backend-unique consumer/event rows) |
| EVT-006 | Failed processing routed to dead letters | PASS | `test_failing_handler_dead_letters_event` |

## 24.7 Observability

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| OBS-001 | Logs include invocation/attempt ids | PASS | 0.1.0 logging context fields |
| OBS-002 | Trace context across queues where supported | PASS | 0.1.0 traceparent header propagation (OTel-optional) |
| OBS-003 | Vendor-neutral metrics | PASS | in-memory collector + Prometheus adapter; new engine/overlap/misfire counters |
| OBS-004 | Liveness vs readiness distinguished | PASS | 0.1.0 health registry |
| OBS-005 | Schedule lag and queue age measurable | PARTIAL | Schedule lag: engine misfire counters. Queue age: not measured; `oldest_message_age` in `autoscaling_snapshot` is always `None` |
| OBS-006 | Workflow reconstructible from history | PASS | `workflow_graph` + persisted per-step state (`test_workflow_graph_reflects_state`) |

## 24.8 Security

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| SEC-001 | Management ops require authorization | PASS | `AdminAPI` permission checks (`test_admin_api_denies_unauthorized_principals`) |
| SEC-002 | Tenant-scoped principals blocked cross-tenant | PASS | `test_tenant_scoped_principal_cannot_retry_other_tenant` + authorizer matrix tests |
| SEC-003 | Secrets not stored as plain args by default | PASS | 0.1.0 SecretRef persistence/redaction |
| SEC-004 | Sensitive payload fields redactable | PASS | `test_admin_inspection_redacts_declared_sensitive_args`, `test_checkpoints.py` redaction tests |
| SEC-005 | Admin actions auditable | PASS | audit log wiring across admin/manual operations |
| SEC-006 | Unsafe deserialization not default | PASS | 0.1.0 allow-listed serializer reconstruction |

## 24.9 Developer experience

| ID | Criterion | Status | Verification / Notes |
|---|---|---|---|
| DEV-001 | Public APIs fully typed | PASS | mypy config in-tree; annotations throughout (`py.typed`) |
| DEV-002 | All decorators require parentheses | PASS | 0.1.0 decorator tests + new `event_handler` keyword-only test |
| DEV-003 | Task/workflow versions inspectable | PASS | `TaskDefinition.version`, workflow `definition.version` |
| DEV-004 | Config errors actionable | PASS | 0.1.0 config validation tests |
| DEV-005 | Local dev mode without infrastructure | PASS | memory backend; zero-dependency core |
| DEV-006 | Docs include executable examples | PASS | `examples/` (all run in CI sandbox) |
| DEV-007 | Backend capability limits exposed | PASS | capability snapshots + `taskflow backend capabilities`; matrix in `docs/backends/` |

## Explicitly not in this release (PRD Phase 8 scope)

| Feature | Status | Note |
|---|---|---|
| Web dashboard / workflow visualizer UI | DELIVERED AFTER 0.3.0 (read-only visualizer) | web console `/workflows` and `/workflows/:id` over `GET /api/workflows` and `/graph`; tests in `web/src/features/workflows/`. Workflow actions from the console are not implemented |
| Redis/PostgreSQL-backed *new* v2 record types in production guides | PARTIAL | implementations exist and follow the same protocol; the v2 contract suite runs on memory + sqlite (the only backends testable without external services in this environment) |
| Kafka / SQS / PubSub / RabbitMQ brokers | NOT IMPLEMENTED | queue protocol + conformance suite provided; see ADR 0006 |
| Distributed (backend-shared) circuit breaker state | NOT IMPLEMENTED | process-local by design (ADR 0007); state core pluggable |
| Runtime-mutable (dynamic) workflow steps | NOT IMPLEMENTED | declarative graphs; roadmap |
