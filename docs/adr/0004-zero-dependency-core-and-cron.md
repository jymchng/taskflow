# ADR 0004: Zero-dependency core, cron parser in-tree

**Status:** accepted · **Date:** 2026-11-30

## Context

The PRD prefers the standard library and a small dependency footprint, but
also says cron parsing should use a well-maintained library behind an internal
abstraction. The delivery environment cannot rely on network installs.

## Decision

The core ships a self-contained five-field cron parser (vixie semantics:
ranges, steps, lists, names, 7=Sunday, dom/dow OR rule) behind `CronTrigger`.
When the optional `croniter` dependency is installed, six-field (extended)
expressions delegate to it through the same trigger interface — satisfying the
"maintained dependency behind an abstraction" requirement for users who need
extended syntax without taxing the core.

## Consequences

- `pip install taskflow` works with zero dependencies.
- Extended cron syntax requires `taskflow[cron]`; basic five-field covers the
  PRD's stated requirement set.
- DST handling: nonexistent local times resolve with fold=0 semantics;
  repeated ones follow the vixie-cron convention on both evaluation paths;
  documented in the cron module docstring and tested.

