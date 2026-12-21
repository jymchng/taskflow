# ADR 0001: Backend-agnostic protocol architecture

**Status:** accepted · **Date:** 2026-11-30

## Context

The PRD requires interchangeable execution infrastructure (memory, SQLite,
Redis, PostgreSQL; future brokers) without changing application code, while
keeping a zero-dependency core.

## Decision

Infrastructure is isolated behind four protocol families (`QueueBackend`,
`PersistenceBackend`, `ResultStore`, `CoordinationBackend`) plus `Executor`,
`Serializer`, `Middleware`, and trigger abstractions. Concrete backends live
in `taskflow.backends.*` and import optional dependencies only. The core
package declares no runtime dependencies.

Higher-level features (rate limiting, concurrency slots, scheduler
coordination) are built exclusively on the small `CoordinationBackend`
primitive set (locks with fencing, window counters, sliding event counts,
token buckets, lease sets), so each new backend implements ~10 primitive
operations instead of re-implementing features.

## Consequences

- Application code and the core are importable without any third-party
  dependency.
- Feature parity is enforced by shared contract suites, not by hope.
- Some backends have documented, capability-gated limitations (Redis admin
  queries; SQLite single-host throughput).

