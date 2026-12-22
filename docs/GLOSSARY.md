# Glossary

The vocabulary used across taskflow's code and documentation. Alphabetical.

**Admin API.** The `AdminAPI` façade over management operations: each declares
a permission, is authorized before the scheduler is touched, audited
afterwards, and redacts sensitive arguments on inspection
([ADR 0010](adr/0010-rbac-at-admin-boundary.md)).

**Application event.** A named event persisted in the durable event log and
dispatched to `@event_handler(...)` functions; distinct from the in-process
lifecycle bus, at-least-once, with optional consumer deduplication.

**At-least-once.** The delivery guarantee: every accepted task is delivered one
or more times, and duplicates are possible after crashes or lease expiry. The
only delivery claim taskflow makes.

**Audit log.** An append-only record of manual interventions (retry, cancel,
schedule mutations, dead-letter and workflow operations, event replay) with
actor, action, target, details and tenant, on all four persistence backends.

**Backend.** A concrete implementation of one or more backend protocols:
Memory, SQLite, Redis, PostgreSQL, or a third-party/custom one.

**Backend protocol.** The `typing.Protocol` interface for a backend family:
`QueueBackend`, `PersistenceBackend`, `ResultStore`, `CoordinationBackend`,
plus extension protocols such as `Executor`, `Serializer` and `Middleware`.

**Capability.** A feature a backend declares (`delayed_delivery`, `priority`,
`visibility_timeout`, `distributed`, `durable`, `acknowledgement`, ...).
taskflow validates critical capabilities at startup and raises
`UnsupportedCapabilityError` rather than pretending.

**Checkpoint.** An opt-in durable snapshot of task progress written through
`context.checkpoint.save/load`, versioned and atomically upserted via the
persistence backend.

**Circuit breaker.** A CLOSED/OPEN/HALF_OPEN guard around a repeatedly failing
dependency; open circuits fail fast with `CircuitOpenError`. Process-local,
with a pluggable state core ([ADR 0007](adr/0007-circuit-breakers-process-local.md)).

**Claim.** The atomic act of taking ownership of a message (worker) or a due
schedule (scheduler engine), recorded under a lease.

**Coordination backend.** The primitive set for distributed limits and locks:
fencing locks, window counters, sliding event counts, token buckets and lease
sets. Higher-level limits are built exclusively on it.

**Dead letter.** A record for a task or event delivery that cannot or should not
be retried, classified as `exhausted`, `poison`, `queue_wait_timeout` or
`unknown_task`, with a payload snapshot; it can be inspected, retried with
modified arguments, archived, discarded or exported.

**Fan-out / fan-in.** Running one invocation per item of a collection
(`map_over=[...]`) and joining the ordered results afterwards.

**Fencing token.** A monotonic counter incremented on every claim. Finalizing
an execution requires the matching fence, so a stale owner that lost its lease
cannot overwrite the current owner's state.

**Fixed-rate / fixed-delay.** Interval modes: fixed-rate fires stay on the
anchor grid (`anchor + n × every`); fixed-delay measures the next fire from the
previous one, so slow runs never accumulate backlog.

**Idempotency key.** A caller-supplied key on `enqueue(...)` that makes
duplicate submissions return the original handle; atomic on backends with
unique constraints or `SET NX`, within the retention window.

**Invocation.** The persisted unit of work for one task call: arguments, state,
attempts, tenant, schedule linkage and timestamps. Each try at running it is an
execution attempt, recorded with a fence and a status
([state machine](architecture/lifecycle.md)).

**Lease / visibility timeout.** Time-bounded ownership of a claimed message
(`lease_seconds`, default 300s); expiry makes it recoverable and redeliverable,
and heartbeats renew it.

**Misfire.** A scheduled fire missed because the scheduler was down or
backlogged. The misfire policy (`skip`, `fire_once`, `fire_latest`, `fire_all`
with a catch-up limit) decides what runs.

**Outbox.** A transactional dispatch buffer: the invocation record and its
dispatch intent commit in one transaction, then a dispatcher relays the intent
to the queue (with lease-based batch claims and recovery), so a task cannot
exist without a way to be delivered.

**Overlap policy.** What a schedule does when its previous fire is still
active: `allow`, `forbid`, `queue`, `coalesce` or `replace`
([ADR 0009](adr/0009-overlap-policies-engine-enforced.md)).

**Poison message.** A task failing with the same error signature repeatedly;
once the threshold is reached, retries stop and it is dead-lettered with
classification `poison`.

**Principal.** The acting identity for an admin operation: a name, held roles
or permissions, and an optional tenant scope.

**Queue.** A named transport channel for task messages; a queue backend
implements claims, leases, acknowledgements, rejections, recovery, pause and
statistics.

**Queue-wait deadline.** `queue_wait_timeout`: an invocation that waited too
long without starting becomes `TIMED_OUT` without executing and is
dead-lettered.

**Retry policy.** The rules deciding whether a failed attempt is retried and
after how long: `retry_on`, `non_retryable_on`, a custom predicate, attempt
budget, and fixed/linear/exponential/jitter/custom delays capped by
`max_delay`.

**Saga.** A workflow pattern where failure runs compensating actions for
completed steps in reverse completion order; compensations are persisted and
their outcomes recorded.

**Schedule.** A persisted entity describing when a task fires: trigger,
timezone, misfire and overlap policies, lifecycle status, tenant and revision.

**Schedule revision.** A counter bumped on every schedule mutation. The engine
validates the revision it claimed before advancing, so stale advancements from
a concurrent pause or update are discarded.

**Submission.** A task invocation accepted over HTTP by `taskflow.webadmin`.
The submission id currently equals the invocation id; the `taskflow remote`
CLI and `taskflow.remote.RemoteClient` are its clients
([remote submission](remote-submission.md)).

**Soft timeout.** A warning-only deadline that logs and emits
`TaskSoftTimedOut` without cancelling the task.

**Task.** A decorated callable plus its `TaskDefinition`: name, queue, retry and
timeout settings, concurrency/rate limits, tags, execution profile, resource
requirements and other options. Decorators are factories; parentheses are
mandatory (`@task()`).

**Task context.** `TaskContext`, injected into a task (a `context` parameter or
`TaskContext` annotation): ids, attempt, queue, worker, deadline, tenant,
logger, cooperative cancellation and checkpoint access.

**Tenant.** An application-defined isolation label carried on records and
principals, used to scope admin operations; logical isolation, not a separate
database or credential per tenant.

**Trigger.** The object that computes fire times: one-shot, interval, cron,
calendar, composite (AND/OR with exclusions) or event-driven.

**Worker.** The runtime that claims messages, executes them through executors,
persists results, acknowledges and heartbeats. On shutdown it drains: stop
claiming, finish within `drain_grace`, cancel cooperatively, hand back
unacknowledged messages, deregister.

**Workflow.** A dependency graph of steps (`Workflow`, `Step`,
`ParallelGroup`) with persisted per-step state, conditions, cancellation,
retry and compensation. Suspension parks a `wait_for_event` step without
occupying a worker until a matching event is emitted or an operator resumes.

**Web console.** The Vite/React admin UI under `web/`, backed by the
`taskflow.webadmin` FastAPI service (`[web]` extra). It manages schedules and
runs and exposes remote submission ([web console](web-console.md)).
