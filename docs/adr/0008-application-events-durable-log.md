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
  retries use bounded exponential backoff and never block task lifecycle.
- Event-triggered schedules (`EventTrigger`) subscribe through the same
  engine, and suspended workflows resume from emitted events — one emission
  path drives all three consumers.
- Replay is audited and can target an isolated consumer prefix, keeping
  dedup bookkeeping intact.
