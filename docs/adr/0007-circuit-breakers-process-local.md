# ADR 0007: Circuit breakers are process-local with a pluggable state core

**Status:** accepted · **Date:** 2026-12-01

## Context

The PRD asks for circuit breakers around repeatedly failing downstream
dependencies (8.3) usable independently of retry policies. Distributed
breaker state (shared across workers through backend coordination primitives)
is desirable but heavier: it adds a coordination read/write on every task
attempt.

## Decision

`CircuitBreaker` implements the full CLOSED/OPEN/HALF_OPEN state machine
in-process, with all state transitions isolated behind small methods
(`record_success`, `record_failure`, `allow_attempt`) so a backend-backed
implementation can replace them later. A `CircuitBreakerRegistry` keys
breakers by name so several tasks referencing one dependency share state.
Tasks declare breakers via `circuit_breaker=CircuitBreakerSpec(...)`; an open
circuit raises `CircuitOpenError`, which counts as a failed attempt and
follows the task's retry policy.

## Consequences

- Honest scope: breaker state is per-process and documented as such — two
  workers each track their own failure counts. The PRD's distributed-limit
  acceptance criteria (DST-006) cover concurrency limits (implemented over
  lease sets), not breakers.
- Standalone use is first-class: `await breaker.execute(fn)` works without a
  scheduler.
- Deterministic tests: a clock function is injectable.

# ADR 0008: Application events are a durable log, not the lifecycle bus

**Status:** accepted · **Date:** 2026-12-01

## Context

Taskflow already has an in-process, best-effort event bus for internal
lifecycle notifications (`taskflow.events`). The enhancement PRD introduces
application-level events (PRD 7) with durability, routing, deduplication,
dead-lettering and replay — semantics the lifecycle bus intentionally does
not provide.

## Decision

The application event engine (`taskflow.app_events`) is a separate subsystem
that **persists** events through the persistence backends (append-only event
log), dispatches to `@event_handler(...)` functions with at-least-once
semantics and retries, marks finally-failed deliveries dead-lettered, keeps
exactly-once consumer bookkeeping for `dedup=True` handlers, and supports
audited replay (dry-run capable). Internal lifecycle events remain on the
existing best-effort bus. The two systems share only the event-type matching
helper.

## Consequences

- Handlers are plain application functions (no task registration required);
  retries use bounded exponential backoff, never block task lifecycle.
- Event-triggered schedules (`EventTrigger`) subscribe through the same
  engine, and suspended workflows resume from emitted events — one emission
  path drives all three consumers.
- Replay is audited and can target an isolated consumer prefix, keeping
  dedup bookkeeping intact.

# ADR 0009: Overlap policies are enforced by the scheduling engine

**Status:** accepted · **Date:** 2026-12-01

## Context

PRD 4.6 requires schedule-level overlap behavior (allow/forbid/replace/
queue/coalesce) independent of queue-specific features, enforceable across
distributed schedulers.

## Decision

Overlap is evaluated by the engine **after** atomically claiming a schedule
and **before** dispatching fires. Active executions of a schedule are found
through the persisted invocations (`schedule_id` linkage). Policies:

- `allow` — dispatch always (default; unchanged behavior).
- `forbid` — skip the occurrence (recorded via the engine's overlap
  counters) and advance normally.
- `queue` — defer: release the claim without advancing so the fire stays due
  and is retried next tick until the active execution finishes.
- `coalesce` — skip while an execution is active (the pending occurrence
  merges into it); several missed fires are already batched by misfire
  policies.
- `replace` — best-effort cancel of the active invocation(s), then dispatch.

The engine's claim/advance remains atomic per schedule, so multiple
schedulers evaluate the same policy consistently (SCH-008 under the
supported coordination guarantees).

## Consequences

- `queue` re-claims each tick while blocked — bounded by the claim lease and
  harmless for typical cadences; documented in the scheduling guide.
- `replace` cancellation is cooperative: an invocation that has not started
  moves to CANCELLED. A running one is only asked to stop if this process runs
  it; otherwise it runs on beside the new one.

# ADR 0010: RBAC enforced at the administration boundary

**Status:** accepted · **Date:** 2026-12-01

## Context

PRD 15 requires management APIs to be authenticated and authorized; PRD 17.2
specifies roles including tenant-scoped ones; SEC-001/SEC-002 require
authorization enforcement and tenant isolation.

## Decision

Authorization is centralized in `AdminAPI`: every operation declares the
`Permission` it needs; the pluggable `Authorizer` (default:
`DefaultAuthorizer` role matrix) decides; denials raise
`AuthorizationError` **before** the scheduler is touched. Tenant-scoped
principals are additionally restricted to their tenant's records — and to
tenant-scoped records only (a tenant principal cannot touch unscoped global
records). Outcomes are audited with the acting principal. The CLI and direct
`Scheduler` methods remain unguarded (they are the application's own
in-process surface); enforcement applies to the administration boundary,
which deployments expose to operators.

## Consequences

- Applications with exotic needs implement the two-method `Authorizer`
  protocol; the role matrix is data, not logic.
- Anonymous principals are denied unless explicitly allowed
  (`DefaultAuthorizer(allow_anonymous=True)`).
- Audit records for admin operations record actor, action, target and
  tenant, satisfying SEC-005/REL-008 without duplicating scheduler logic.
