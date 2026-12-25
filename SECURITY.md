# Security policy

taskflow is a pre-1.0 library. This document covers which releases receive
security fixes, how to report a vulnerability privately, and the security
properties the framework does and does not provide.

## Supported versions

| Version | Supported |
|---|---|
| 0.2.x | Yes — fixes land in the latest 0.2.x release |
| < 0.2 | No |

The `main` branch is the development line. Because the project is still 0.x,
minor releases may contain breaking changes; the public API and compatibility
rules are described in [docs/api/index.md](docs/api/index.md) and
[docs/development/testing.md](docs/development/testing.md). Security fixes are
not backported to older 0.x releases by default.

## Reporting a vulnerability

**Do not open a public issue for a security problem.**

Report privately through GitHub Security Advisories:

1. Open <https://github.com/jymchng/taskflow/security/advisories/new>.
2. Describe the impact, the affected version or commit, the environment, and a
   reproduction (code, configuration, commands).
3. Include any suggested fix or mitigation if you have one.

A useful report states:

- the taskflow version (`taskflow version`) and Python version;
- which backend(s) are involved (memory, SQLite, Redis, PostgreSQL, custom);
- the smallest reproduction you can manage, and whether it requires
  configuration beyond the defaults;
- the attack scenario (who can do what, and what they gain);
- whether RBAC, tenant scoping, redaction, serialization or a backend is
  central to the issue.

Maintainers will acknowledge the advisory, triage it, ask for details if
needed, and coordinate the fix, advisory text and credit with you. Please give
the project a chance to release a fix before public disclosure. No email
address is used for security reports.

## Security model

taskflow is a task framework embedded in your application, not an identity
provider. Its security posture is only as strong as the process, the
administration surface and the backend it runs on.

### Trust boundaries

- **Application code is trusted.** It defines and registers tasks and runs in
  your process. Task code has the privileges of the worker that executes it.
- **`AdminAPI` is the authorization boundary.** Every management operation
  declares a `Permission`, is checked before the scheduler is touched, and is
  audited afterwards ([ADR 0010](docs/adr/0010-rbac-at-admin-boundary.md)).
  Direct `Scheduler` methods and the CLI are unguarded in-process surfaces by
  design.
- **Backends are trusted infrastructure.** Whoever can read or write the Redis,
  PostgreSQL or SQLite store controls task data, schedules and audit records.
  taskflow does not defend against a compromised backend.
- **Task arguments cross a trust boundary if producers are less trusted than
  consumers.** Validate them in task code; passing untrusted values to a task
  is passing them to arbitrary Python code you wrote.

### Authentication versus authorization

taskflow authorizes; it does not authenticate. `Principal` objects (name,
roles, optional tenant) are constructed by your application. You must
establish identity first — through your web layer's session, SSO, mTLS or
similar — and only then call `AdminAPI` with a principal derived from it.

### RBAC and tenant scoping

- `DefaultAuthorizer` implements the built-in role matrix (administrator,
  operator, developer, viewer, tenant administrator, tenant operator);
  anonymous principals are denied unless `allow_anonymous=True` is set
  explicitly.
- Authorization is pluggable through the two-method `Authorizer` protocol.
- Tenant-scoped principals are restricted to records of their own tenant and
  cannot touch tenant-unscoped (global) records.
- Tenant isolation is enforced at the administration boundary and threaded
  through schedules, dead letters, application events and audit records. It is
  logical scoping inside one backend, not a substitute for separate backend
  credentials or databases when tenants are mutually untrusted.

### Payload protection

- `SecretRef` persists only a reference (for example `env:REPORT_API_KEY`) and
  renders as `***`; resolution is the application's responsibility.
- `sensitive_args=` on tasks and `redact_mapping` (declared keys plus
  heuristics) redact inspection output and logs, whether an argument was passed
  by name or by position. `AdminAPI` and dead-letter exports hide all arguments
  of a task that is not registered in their process.
- **Redaction is display-time, not encryption.** Arguments are stored in the
  backend unless you pass a `SecretRef`. Protect the backend itself.
- The default serializer is JSON with typed tags and allow-listed
  reconstruction. `SizeLimitedSerializer` rejects oversized payloads.
  `SignedSerializer` adds HMAC-SHA256 integrity (not confidentiality); keys
  must be distributed out-of-band to every producer and consumer.

### Delivery and execution

- Delivery is **at-least-once**; exactly-once execution is not claimed.
  Duplicate execution is possible by design after crashes or lease expiry.
  Make tasks idempotent or use `idempotency_key=` (see
  [docs/architecture/guarantees.md](docs/architecture/guarantees.md)).
- Leases, compare-and-set transitions and fencing tokens stop stale workers
  from committing results. They protect state integrity, not the business
  effects of a duplicate execution.
- Process/thread executors are not security sandboxes. Do not execute
  untrusted code as a task without an external isolation mechanism.

### Audit

Manual interventions append records to an audit log on every backend
(`task.retry`, `task.cancel`, schedule mutations, dead-letter operations,
workflow operations, event replay) with actor, target, details and tenant.
The log supports accountability; it is not tamper-proof against backend
administrators.

## In scope

- Authorization bypass at the `AdminAPI` boundary, or a management operation
  that is not permission-checked.
- Tenant isolation escapes in admin operations or tenant-filtered queries.
- Leakage of declared sensitive arguments, `SecretRef` values or redaction
  bypasses in inspection/logging output.
- Unsafe deserialization, allow-list bypasses, or size-limit bypasses.
- HMAC signature verification bypass in `SignedSerializer`.
- SQL injection or equivalent query construction flaws in the shipped
  backends.
- Denial of service through crafted task payloads or configurations reachable
  from untrusted input.
- Fencing/lease flaws that let a stale owner overwrite authoritative state.

## Out of scope

- Vulnerabilities in optional dependencies (redis, psycopg, croniter,
  pydantic, prometheus-client, opentelemetry) — report them upstream.
- Deployments that expose an administration surface without authentication, or
  that enable `allow_anonymous=True` on purpose.
- Attacks that require control of the backend, the database, the host or the
  worker process.
- Duplicate task execution inherent to at-least-once delivery (use
  idempotency keys).
- Tasks that pass plaintext secrets as ordinary arguments instead of
  `SecretRef`.
- Vulnerabilities in application task code, workflows or plugins.
- Social engineering and physical access.

## Hardening guidance

1. **Authenticate before you authorize.** Never expose `AdminAPI` or the CLI
    to unauthenticated users; keep anonymous access disabled.
2. **Scope principals per tenant** and give each tenant its own principal,
    credentials and (where trust is low) its own backend/database.
3. **Declare `sensitive_args=`** and pass `SecretRef` instead of plaintext
    secrets. Redact logs at the source.
4. **Use the signed serializer** when the queue or backend crosses a trust
    boundary, rotate keys deliberately, and keep payload size limits enabled.
5. **Harden the backend:** Redis with authentication/TLS, `noeviction` and a
    private network; PostgreSQL with a least-privilege role and TLS; SQLite
    with restrictive file permissions on local disk.
6. **Run workers with least privilege** and treat task code as privileged
    code. Do not run untrusted code without external isolation.
7. **Monitor the audit log**, watch for advisories on the repository, and pin
    released versions.
