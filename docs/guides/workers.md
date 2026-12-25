# Guides: workers

## Running a worker

In-process (development):

```python
worker = Worker(scheduler=scheduler, queues=("default", "reports"), concurrency=10)
await worker.start()
...
await worker.stop(grace=30.0)
```

As a process (production) — `myapp.tasks` must be importable:

```bash
taskflow --config taskflow.toml worker start \
    --app myapp.tasks --queues default,reports --concurrency 10
```

`taskflow.toml` picks the backends shared with the application:

```toml
[taskflow]
backend = "sqlite"           # the CLI supports memory (default) and sqlite
sqlite_path = "app.sqlite3"

[taskflow.worker]
concurrency = 10
```

`TASKFLOW_WORKER_*` environment variables override `[taskflow.worker]`, and
command flags override both; [cli.md](../cli.md) lists every worker setting.

SIGINT/SIGTERM trigger graceful shutdown (main thread only).

## Lifecycle

```
INITIALIZING → STARTING → RUNNING → DRAINING → STOPPED
```

Graceful shutdown: stop claiming → wait `drain_grace` (default 30s) for active
tasks → cooperatively cancel the rest → hand unacknowledged messages back →
deregister → `STOPPED`. Tasks requeued this way are redelivered to remaining
workers (at-least-once).

## Concurrency, prefetch and leases

| Option | Default | Meaning |
|---|---|---|
| `concurrency` | 10 | max simultaneous executions per worker (starting limit when adaptive) |
| `adaptive_concurrency` | false | enable the AIMD concurrency controller |
| `min_concurrency` | 1 | hard lower bound for the adaptive pool |
| `max_concurrency` | 64 | hard upper bound for the adaptive pool |
| `target_latency` | 0.25 | p95 latency target in seconds |
| `lease_seconds` | 300 | visibility lease per claimed message |
| `heartbeat_interval` | 30 | heartbeat + lease renewal cadence |
| `poll_timeout` | 1.0 | dequeue wait per loop |
| `drain_grace` | 30 | shutdown grace period |

Lease renewal keeps long tasks claimed, however long they run, as long as
`heartbeat_interval` is well below `lease_seconds`; renewal failure cancels the local
execution (the worker no longer owns the message). Global per-worker
concurrency is the capacity gate; *task-level* (`max_concurrency`) and *queue
level* limits are enforced separately by the limits subsystem.

### Adaptive concurrency

Fixed concurrency wastes capacity when tasks are fast and overwhelms the
backend when they are slow. The optional AIMD controller lets the pool find its
own size between hard bounds:

```python
from taskflow.config import AdaptiveConcurrencyConfig

worker = Worker(
    scheduler=scheduler,
    concurrency=10,                  # starting limit (clamped into the bounds)
    adaptive=AdaptiveConcurrencyConfig(
        enabled=True,
        min_concurrency=2,           # hard floor
        max_concurrency=32,          # hard ceiling
        target_latency=0.25,         # p95 target, seconds
    ),
)
```

or from `taskflow.toml`:

```toml
[taskflow.worker]
adaptive_concurrency = true
min_concurrency = 2
max_concurrency = 32
target_latency = 0.25
```

These bounds cannot exceed the scheduler's executor. The default one allows
`SchedulerConfig.worker_concurrency` tasks at once, or `worker_max_concurrency`
when `worker_adaptive_concurrency` is on and the maximum is higher. The CLI and
the built-in worker need no extra setup. For a `Worker` you create yourself, set
the same `worker_*` fields on the scheduler's config or pass
`Scheduler(executor=AsyncioExecutor(concurrency=...))`.

Every completed task reports its latency into a sliding window. While the
window p95 stays at or below `target_latency` the limit grows by
`increase_step` (default 1); when p95 exceeds the target, or a task/queue
operation raises, the limit is multiplied by `decrease_factor` (default 0.5).
The limit is always clamped to `[min_concurrency, max_concurrency]`, and the
initial `concurrency` is clamped too, so misconfiguration cannot escape the
bounds (invalid bounds raise `ConfigurationError` at construction).

Scale-down is graceful: the worker stops claiming first and lets in-flight
tasks finish (nothing is cancelled and no claim is lost), then claims again
once the pool is under the new limit. `worker.pool_metrics()` reports the
current limit, active count, claimed/executed/failed counters, queue depth and
p95 latency; the web console exposes the same data on `GET /api/workers`
(see `docs/web-console.md`).

## Multiple workers

Run any number of worker processes against shared backends. Claims are atomic
(no duplicates); each worker registers with hostname/pid identity, heartbeats
every interval, and is listed via `scheduler.list_workers()` /
`taskflow task list` style admin commands. Workers that stop heartbeating are
marked `lost` by the engine and their claims are recovered.

## Health

```python
worker.health()
# {"worker_id": "wrk_...","state": "running", "queues": [...],
#  "concurrency": 10, "active": 3,
#  "counts": {"claimed": 120, "succeeded": 117, "retried": 2, ...},
#  "adaptive": {"enabled": true, "limit": 10, "min_concurrency": 2, ...}}
```

Wire this into your readiness probes via `scheduler.health()` or the
`taskflow backend health` command.

# Guides: middleware and events

## Middleware

```python
from taskflow import middleware

@middleware(priority=100, enabled=True)
class AuditMiddleware:
    async def before_enqueue(self, invocation, definition): ...
    async def before_execution(self, context, definition): ...
    async def after_execution(self, context, definition, result): ...
    async def on_failure(self, context, definition, exception): ...
    async def on_retry(self, context, definition, exception, delay): ...
    async def on_timeout(self, context, definition): ...

scheduler.add_middleware(AuditMiddleware())                     # global
scheduler.add_middleware(TenantGuard(), queue="payments")       # queue-scoped
scheduler.add_middleware(Tracing(), task="reports.generate")    # task-scoped
```

Deterministic order: `(priority, registration sequence)`, lower first;
`after_*`/`on_*` hooks run in reverse (stack) order. Failure semantics:

- **Critical** hooks (`before_enqueue`, `before_execution`): a raised
  exception fails the task safely *before* execution/acknowledgement.
- **Best-effort** hooks (`after_execution`, `on_failure`, `on_retry`,
  `on_timeout`): exceptions are logged and swallowed — they can never corrupt
  lifecycle state or block acknowledgements.

Built-ins: `LoggingMiddleware`, `TimingMiddleware`, `MetricsMiddleware`,
`ErrorReportingMiddleware` (auto-added: timing + metrics unless
`metrics_enabled=False`).

## Events

Events are best-effort notifications, distinct from middleware:

```python
from taskflow.events import TaskSucceeded, WorkerLost, EventBus

unsub = scheduler.on(TaskSucceeded, lambda event: metrics.incr("done"))
scheduler.on(WorkerLost, alert_oncall)              # async handlers supported
unsub()                                             # unsubscribe
```

Handlers run in registration order; async handlers are fire-and-forget tasks
with error isolation; `EventBus.emit_and_wait` / `drain` exist for tests and
shutdown. Full event list: `taskflow/events/events.py` (TaskEnqueued,
TaskStarted, TaskSucceeded, TaskFailed, TaskRetried, TaskCancelled,
TaskTimedOut, TaskDeadLettered, WorkerStarted/Stopped/Lost, ScheduleFired/
Paused/Resumed, BackendDisconnected/Reconnected, ...).
