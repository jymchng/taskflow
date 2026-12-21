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
backend = "sqlite"           # or redis / postgres (see docs/backends/)
sqlite_path = "app.sqlite3"

[taskflow.worker]
concurrency = 10
```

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
| `concurrency` | 10 | max simultaneous executions per worker |
| `lease_seconds` | 300 | visibility lease per claimed message |
| `heartbeat_interval` | 30 | heartbeat + lease renewal cadence |
| `poll_timeout` | 1.0 | dequeue wait per loop |
| `drain_grace` | 30 | shutdown grace period |

Lease renewal keeps long tasks claimed; renewal failure cancels the local
execution (the worker no longer owns the message). Global per-worker
concurrency is the semaphore; *task-level* (`max_concurrency`) and *queue
level* limits are enforced separately by the limits subsystem.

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
#  "counts": {"claimed": 120, "succeeded": 117, "retried": 2, ...}}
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
await scheduler.on(WorkerLost, alert_oncall)        # async handlers supported
unsub()                                             # unsubscribe
```

Handlers run in registration order; async handlers are fire-and-forget tasks
with error isolation; `EventBus.emit_and_wait` / `drain` exist for tests and
shutdown. Full event list: `taskflow/events/events.py` (TaskEnqueued,
TaskStarted, TaskSucceeded, TaskFailed, TaskRetried, TaskCancelled,
TaskTimedOut, TaskDeadLettered, WorkerStarted/Stopped/Lost, ScheduleFired/
Paused/Resumed, BackendDisconnected/Reconnected, ...).
