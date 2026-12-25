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
- `queue` — defer: release the claim without advancing so the fire stays
  due and is retried next tick until the active execution finishes.
- `coalesce` — skip while an execution is active (the pending occurrence
  merges into it); several missed fires are already batched by misfire
  policies.
- `replace` — best-effort cancel of the active invocation(s), then dispatch.

Event-driven schedules have no due time to claim: a short coordination lock per
schedule takes its place, and `queue` is refused because nothing can stay due.

The engine's claim/advance remains atomic per schedule, so multiple
schedulers evaluate the same policy consistently (SCH-008 under the
supported coordination guarantees).

## Consequences

- `queue` re-claims each tick while blocked — bounded by the claim lease
  and harmless for typical cadences; documented in the scheduling guide.
- `replace` cancellation is cooperative: an invocation that has not started
  moves to CANCELLED. A running one is only asked to stop if this process runs
  it; otherwise it runs on beside the new one.
