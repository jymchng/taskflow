# Advanced reliability guide

This guide covers the advanced reliability layer: circuit breakers, poison
messages, dead-letter management, the audit log and RBAC. The base
mechanics (retries, leases, fencing, dead letters, idempotency) are in
[reliability.md](reliability.md).

## Circuit breakers (PRD 8.3)

Protect tasks from repeatedly failing downstream dependencies:

```python
from taskflow import CircuitBreakerSpec, task

@task(
    circuit_breaker=CircuitBreakerSpec(
        name="payment-gateway",
        failure_threshold=5,
        recovery_timeout=30,
        success_threshold=2,
    ),
    retries=3,
)
async def charge(payment_id: str) -> dict: ...
```

State machine: `CLOSED → (failures ≥ threshold) → OPEN → (after recovery
timeout) → HALF_OPEN → (successes ≥ threshold) → CLOSED`; any half-open
failure re-opens. While open, attempts fail immediately with
`CircuitOpenError` — the function is never called — and the failed attempt
follows the normal retry policy.

Breakers are process-local (ADR 0007) and shared by name through
`CircuitBreakerRegistry`; standalone use works without a scheduler:

```python
breaker = CircuitBreaker("downstream", failure_threshold=3)
result = await breaker.execute(call_fn)
```

Open breakers appear in `scheduler.diagnostics()["open_circuit_breakers"]`.

## Poison-message detection (PRD 8.5 / REL-007)

A message that fails deterministically (malformed payload, incompatible
schema) must not loop for the full retry budget. The worker tracks
consecutive *identical* error signatures (exception type + normalized
message); once the run length reaches the threshold, retries stop and the
invocation is dead-lettered with `classification="poison"`.

```python
@task(retries=20, poison_threshold=3)
async def parse(payload: str) -> dict: ...
```

The threshold is per task (`poison_threshold=`) or global
(`SchedulerConfig(poison_threshold_default=5)`). Flaky errors (different
messages) reset the run length, so transient failures still use the full
retry policy.

### Custom failure signatures

By default the signature is the exception type plus a hash of its message.
When that is too coarse or too fine, pass `poison_signature=` to decide what
"identical" means for a task. The callable receives the exception and returns
the signature string:

```python
def strict_signature(exc: BaseException) -> str:
    """Only the exact payload counts as the same failure."""
    cause = type(exc.__cause__).__name__ if exc.__cause__ else "none"
    return f"{type(exc).__name__}:{exc.args!r}:{cause}"


def lenient_signature(exc: BaseException) -> str:
    """Group flaky upstream errors by type only."""
    return type(exc).__name__


@task(retries=20, poison_threshold=3, poison_signature=strict_signature)
async def parse(payload: str) -> dict: ...
```

A stricter signature is useful when distinct transient errors serialize
identically (for example a shared `str(exc)`); a looser one when an upstream
appends a changing request id to every message and the run length never
accumulates. The return value may be any object: non-strings are coerced with
`str` and long values are hashed, so the marker stored in message headers
stays bounded. A signature that raises falls back to the default. The option
can also be set scheduler-wide with
`SchedulerConfig(poison_signature_default=...)`; a task-level signature wins.

## Dead-letter management (PRD 8.4)

Dead letters now carry a classification (`exhausted`, `poison`,
`queue_wait_timeout`, `unknown_task`), an argument/kwargs snapshot, the
tenant and archive state. Every operation is audited (REL-008):

```python
letters = await scheduler.list_dead_letters(limit=50)
letter = letters.items[0]

# Fix the cause, then retry with corrected arguments:
handle = await scheduler.retry_dead_letter(
    letter.id, kwargs_override={"mode": "fixed"}, actor="ops-oncall"
)

await scheduler.archive_dead_letter(letter.id, actor="ops-oncall")
await scheduler.discard_dead_letter(letter.id, actor="ops-oncall")   # destructive
data = await scheduler.export_dead_letters()                        # JSON export
outcome = await scheduler.bulk_retry_dead_letters(limit=100, actor="ops-oncall")
print(list(outcome))    # ids of the retried dead letters
print(outcome.failed)   # {id: reason} of those that could not be retried
```

A bulk retry takes the newest open dead letters first and retries each run once,
even if it has several; the older ones are resolved with it. An entry that
cannot be retried, for example because its run was deleted or has succeeded
since, stays open and does not stop the others. Archive or discard it when it is
no longer needed.

CLI: `taskflow dead-letter list|inspect|retry|archive|discard|export`
(discard requires `--yes`).

## Queue-wait deadlines (PRD 5.3)

```python
@task(queue_wait_timeout=300)
async def report() -> str: ...
```

An invocation that waited longer than its budget without starting becomes
`TIMED_OUT` (never executed) and is dead-lettered with classification
`queue_wait_timeout`. Soft timeouts (`soft_timeout=`) are warning-only: they
log and emit `TaskSoftTimedOut` without cancelling.

## Checkpoints (PRD 5.5)

```python
@task(checkpointing=True, retries=0)
async def import_dataset(context) -> dict:
    checkpoint = await context.checkpoint.load()
    start = checkpoint["done"] if checkpoint else 0
    for batch in get_batches(start):
        await process(batch)
        await context.checkpoint.save({"done": batch.index + 1})
    return {"batches": batch.index + 1}
```

Checkpoints persist through the configured backend (memory/SQLite/Redis/
PostgreSQL), are versioned (`save(payload, version=n)`) and atomically
upserted. Payloads must be JSON-serializable: any JSON value, not only objects.
NaN and infinity are kept too, on every backend. Compatibility across task code
changes is the author's responsibility — use the version field.

## Audit log (PRD 17.4 / SEC-005)

Manual interventions append records to an append-only audit log on every
backend: `task.retry`, `task.cancel`, `schedule.pause/resume/update/delete/
clone/expire/recalculate`, `deadletter.*`, `workflow.*`, `events.replay`.
Pass `actor=` on scheduler methods to attribute the operation:

```python
await scheduler.retry_task(invocation_id, actor="ops-oncall")
page = await scheduler.list_audit(action="task.retry", limit=50)
```

CLI: `taskflow audit list [--action-filter task.retry]`.

## RBAC (PRD 17.2)

`AdminAPI` is the authorized management boundary (ADR 0010):

```python
from taskflow import AdminAPI, DefaultAuthorizer, Principal, Role

admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
operator = Principal("ops-oncall", roles=(Role.OPERATOR,))
await admin.retry_task(operator, invocation_id)

viewer = Principal("intern", roles=(Role.VIEWER,))
await admin.retry_task(viewer, invocation_id)   # raises AuthorizationError
```

Built-in roles: administrator, operator, developer, viewer,
tenant-administrator, tenant-operator. Tenant-scoped principals are confined
to their tenant's records (and cannot touch global records). Custom roles:

```python
authz = DefaultAuthorizer(custom_roles={"sre": frozenset({Permission.DIAGNOSE, Permission.WORKER_ADMIN})})
```

## Diagnostics and autoscaling signals (PRD 10.3 / 14.5)

```python
report = await scheduler.diagnostics()
# stalled_invocations, outbox_unpublished, queued_without_message,
# unhealthy_workers, queue_backlogs, open_circuit_breakers

snapshot = await scheduler.autoscaling_snapshot()
# queue depths, oldest-message age, invocation counts, worker capacity,
# outbox backlog — consumable by any autoscaler
```

CLI: `taskflow diagnose`.

`queued_without_message` lists tasks that would never run because their message
is lost; `await scheduler.retry_task(task_id)` gives one a new message. It works
on every built-in backend, with the same rules as
[in the CLI](../cli.md#queued-tasks-without-a-message). It reports `cannot check`
for a queue backend without the `message_lookup` capability, and for a
`MemoryQueue` next to persistence that other processes can share, since their
messages cannot be seen.

If several people may requeue the same task, pass a shared `coordination` backend
to the `Scheduler`: its lock lets the second one see that the task already has a
message. With the default, process-local one, both can enqueue a message, which
is an ordinary [duplicate delivery](../architecture/guarantees.md#duplicate-delivery).

The check reads little. For 10,000 queued tasks that all have a message,
SQLite and PostgreSQL need one query for the tasks and one per queue. Redis needs
about 60 round trips: tasks and messages are read 500 at a time. If tasks without a
message are found, a second look adds as much again at most.
