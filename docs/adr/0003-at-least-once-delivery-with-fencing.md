# ADR 0003: Delivery semantics — at-least-once with fencing, no exactly-once claims

**Status:** accepted · **Date:** 2026-11-30

## Context

Acknowledgement timing determines crash semantics. Acking before execution
gives at-most-once (work lost on crash); acking after execution gives
at-least-once (redelivery on crash). The PRD requires the default to favour
reliable recovery and forbids claiming exactly-once without a defensible
guarantee.

## Decision

Default acknowledgement happens **after** terminal-record CAS + result
persistence + fence-checked execution finalization. Consequences are
documented precisely in `docs/architecture/guarantees.md`:

- delivery is at-least-once;
- redeliveries of terminal tasks are detected by the claim CAS and acked
  without re-execution;
- stale owners are fenced off (record-level CAS + per-claim fence tokens);
- exactly-once is explicitly NOT claimed; `idempotency_key` provides
  business-level dedup where backends allow atomic key insertion.

## Consequences

- Duplicate-delivery and lost-ack windows are handled by construction.
- Business handlers that cannot tolerate double effects must use idempotency
  keys — this is stated in every relevant doc.

