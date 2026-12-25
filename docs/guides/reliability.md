# Guides: reliability

Read [architecture/guarantees.md](../architecture/guarantees.md) first — this
guide shows how to *use* the guarantees.

## Retries

```python
@task(
    retries=5,
    retry_backoff="exponential",     # fixed | linear | exponential
    retry_initial_delay=1.0,
    retry_max_delay=300.0,
    retry_jitter=True,
    retry_on=(ConnectionError, TimeoutError),     # empty = everything
    non_retryable_on=(PermissionError,),          # always wins
    retry_predicate=lambda exc, attempt: attempt < 3 and "retryable" in str(exc),
)
async def call_api(): ...
```

Retried tasks re-enter the queue with `attempt+1`; attempt history is visible
via `scheduler.get_execution_history(task_id)`. Exhausted tasks move to
`FAILED`, are written to the dead-letter store, and raise on
`handle.result()`.

## Timeouts

```python
@task(timeout=30, grace_period=5.0)
async def bounded(): ...
```

Async tasks are cancelled at the deadline; sync tasks are abandoned (marked
`TIMED_OUT`) — see guarantees. Timed-out tasks follow retry policy
(`TaskTimeoutError` is retryable).

## Dead letters

```python
page = await scheduler.list_dead_letters()
record = page.items[0]
handle = await scheduler.retry_dead_letter(record.id)   # resolve + re-enqueue
```

Manual retry of any failed task: `await scheduler.retry_task(task_id)` (also
available in the CLI: `taskflow task retry <id>`).

## Idempotency

```python
await scheduler.enqueue(charge, order_id=1, idempotency_key="charge-1")
```

Atomic dedup on SQLite/PostgreSQL/Redis/memory within the retention window
(`TaskDefinition.idempotency_ttl`, default 24h). Re-enqueues with the same key
return the original handle. See guarantees for the exact scope of the promise.

## Crash recovery — what to expect

| Failure | Detected by | Outcome |
|---|---|---|
| worker killed mid-task | queue lease expiry | attempt LOST, task requeued, redelivered |
| worker process dies | missing heartbeats → `WorkerLost` event | claims recovered as above |
| scheduler dies mid-fire | schedule claim lease expiry | another engine claims and fires (once) |
| backend outage | enqueue/claim failures | bounded retries; events emitted; loud errors |

All of these are covered by tests in `tests/reliability/` — treat that suite
as executable documentation.

## Deleting finished tasks

By default every task is kept forever. To delete old ones permanently, set the
number of days to keep them after they finished:

```python
Scheduler(config=SchedulerConfig(retention_days=30), ...)
```

or `retention_days = 30` under `[taskflow]` in the file, or
`TASKFLOW_RETENTION_DAYS=30`. Fractions work. Deleted tasks cannot be brought
back, so try it on a copy of the store first.

Schedulers with a running engine look through all tasks when they start and then
once an hour, in small batches next to their normal work, and log how many they
deleted. Several may do so at once.

A task is deleted with its attempts, result and checkpoint when it succeeded,
failed, timed out or was cancelled, and has not changed for that long. It stays
while something needs it:

- an unresolved dead letter, archived or not. **Every task that fails for good has
  one**, so failed tasks stay until their dead letter is retried or discarded;
- a workflow that has not ended;
- a one-off schedule that is active or paused;
- an idempotency key that has not expired.

Afterwards the task is unknown: `get_task()` raises `TaskNotFoundError`, and
`retry_workflow()` refuses a failed workflow whose succeeded steps are gone.
Schedules, workflow records, dead letters, events and the audit log are not deleted.

On PostgreSQL the space becomes free for new rows through autovacuum. On SQLite
the file keeps its size but reuses the space; `VACUUM` shrinks it.

`retention_days` applies to all tasks. A result alone can expire earlier with
`@task(result_retention=...)`, in seconds.

## Rate limiting and concurrency

```python
from taskflow.core.task import RateLimitSpec

@task(max_concurrency=5)
async def generate_report(): ...

@task(rate_limit=RateLimitSpec(limit=100, window=60.0, algorithm="token_bucket"))
async def call_external_api(): ...
```

- `fixed_window` / `sliding_window` / `token_bucket` algorithms.
- Group by tenant or any key via `RateLimitSpec(key=...)` +
  `enqueue(..., tenant=...)`.
- With a distributed coordination backend (Redis/PostgreSQL/SQLite), limits
  are enforced across workers via atomic primitives; with memory coordination
  they are process-local (documented per backend in docs/backends/).
- Concurrency slots shared between workers have a lease, which the worker renews
  with its heartbeat for as long as the task runs. The slots of a worker that
  dies come free after 5 minutes, or after `lease_seconds` if that is longer.
- A rate limit unsatisfied within `rate_wait_timeout` fails the attempt with
  `RateLimitExceededError` — which follows retry policy.

## Queue-level and global concurrency

```python
Scheduler(
    config=SchedulerConfig(
        queue_limits={"reports": 20},     # max in-flight per queue
        global_concurrency=200,           # max in-flight overall
    ),
)
```

## Graceful shutdown

Workers drain on SIGTERM/SIGINT: stop claiming → wait `drain_grace` → cancel
cooperatively → hand back unacked messages. Schedule the grace period to be
≥ your longest tolerable task; Kubernetes users should align
`terminationGracePeriodSeconds` (see docs/deployment/kubernetes.md).
