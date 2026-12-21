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
