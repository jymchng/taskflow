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
