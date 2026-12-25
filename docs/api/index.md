# API overview

The public surface is intentionally minimal (PRD 25). Everything below is
importable from the top-level package unless noted; backends come from their
integration modules.

## Core

| Name | Purpose |
|---|---|
| `Scheduler` | central facade: registration, enqueueing, schedules, admin APIs |
| `SchedulerConfig`, `WorkerConfig` | typed configuration (TOML/env/defaults) |
| `Worker` | claim/execute/ack runtime |
| `TaskContext` | runtime context injected into tasks; `get_current_context()` |
| `TaskHandle` | `wait` / `result` / `status` / `cancel` / `info` |
| `TaskRegistry` | explicit, deterministic task registration |
| `TaskDefinition` | registration metadata + callable (kind-classified) |
| `TaskState`, `WorkerState`, `ScheduleStatus`, `ExecutionStatus` | lifecycle enums |
| `RateLimitSpec`, `SecretRef` | limits spec; persisted secret references |
| `Workflow`, `Step`, `ParallelGroup`, `WorkflowHandle` | workflow orchestration |

## Decorators (parentheses mandatory)

`@task(...)`, `@schedule(...)`, `@middleware(...)`, `@worker(...)`,
`@on_event(...)` — all keyword-only factories.

## Scheduler API (selected)

```python
# lifecycle
await scheduler.start() / await scheduler.stop(grace=30.0)

# registration
scheduler.register(fn, name=..., replace=False)
scheduler.register_module(module_or_name)

# dispatch
handle = await scheduler.enqueue(task, *args, delay=None, idempotency_key=None,
                                 correlation_id=None, tenant=None, tags=(),
                                 options=None, queue=None, priority=None,
                                 timeout=None, retries=None, **call_kwargs)
handle = await scheduler.enqueue_at(task, at=dt | datetime=dt, **call_kwargs)
handle = await scheduler.schedule_once(task, run_at=dt, misfire_policy="fire_once", ...)
schedule = await scheduler.schedule_interval(task, every=60.0, fixed_rate=True, jitter=None,
                                             align_to=None, ...)
schedule = await scheduler.schedule_cron(task, cron="0 3 * * *", timezone="UTC", ...)
schedule = await scheduler.schedule_calendar(task, rule=CalendarRule(...), ...)

# schedule management
await scheduler.pause_schedule / resume_schedule / cancel_schedule / delete_schedule
await scheduler.reschedule_schedule(id, trigger=..., timezone=..., ...)
await scheduler.get_schedule(id) -> Schedule
await scheduler.list_schedules(status=..., limit=..., offset=...) -> Page

# handles & admin
scheduler.task_handle(task_id)
await scheduler.handle_status / handle_result / handle_cancel / handle_info
await scheduler.list_tasks(status=..., task_name=..., queue=..., worker_id=...,
                           tenant=..., correlation_id=..., tags=..., since=...,
                           until=..., limit=..., offset=...) -> Page
await scheduler.get_task(task_id) -> TaskInvocation
await scheduler.get_execution_history(task_id, limit=..., offset=...) -> Page
await scheduler.retry_task(task_id) -> TaskHandle  # failed, or queued with its message lost
await scheduler.list_workers() -> Page[WorkerRecord]
await scheduler.get_worker(worker_id)
await scheduler.list_queues() -> list[str]
await scheduler.get_queue_stats(name) -> QueueStats
await scheduler.list_dead_letters() -> Page
await scheduler.retry_dead_letter(dead_letter_id) -> TaskHandle | None
await scheduler.health() -> dict

# workflows
handle = await scheduler.run_workflow(workflow, **inputs)
await scheduler.get_workflow(id) / cancel_workflow(id) / list_workflows(...)

# extension points
scheduler.add_middleware(mw, task=..., queue=...)
scheduler.on(EventType, handler) -> Subscription       # exact type (legacy spelling)
scheduler.subscribe(handler, EventType | "task.*", where=..., replay=...) -> Subscription
scheduler.unsubscribe(subscription)
scheduler.events              # EventBus: history(), drain(), pending_count, ...
scheduler.metrics            # InMemoryMetricsCollector snapshot
```

## In-process events

`scheduler.subscribe` is the unified public subscription API for lifecycle
notifications (scheduler/task/worker/schedule/workflow events plus the
application-event bridge). Handles are callable, have `.unsubscribe()` and work
as context managers. Wildcards match dotted topics (`TaskSucceeded` ->
`task.succeeded`), and filters are plain predicates.

```python
from taskflow.events import TaskSucceeded, WorkflowStepFailed

with scheduler.subscribe(handle_success, TaskSucceeded) as sub:
    ...
sub.active  # False after the with block

scheduler.subscribe(log_event, "task.*", where=lambda e: e.task_name.startswith("billing."))
scheduler.subscribe(log_event, "workflow.step.*", replay=10)  # bounded in-memory replay
scheduler.subscribe(alert, "worker.lost")                     # async listeners supported
```

History/replay is an in-process bounded buffer only; the durable log remains
`ApplicationEventEngine` (`scheduler.emit_event`, `list_events`, `replay`). See
[../guides/events.md](../guides/events.md) for the full catalog and semantics.

## Protocols (extension surface)

`QueueBackend` · `PersistenceBackend` · `ResultStore` · `CoordinationBackend`
· `Executor` · `Serializer` (+ `SignedSerializer`, `SizeLimitedSerializer`)
· `Middleware` · `Router`/`RoutingStrategy` · triggers (`CronTrigger`,
`IntervalTrigger`, `CalendarTrigger`, `OnceTrigger`, `build_trigger`) ·
`RetryPolicy` (custom strategies) · `MetricsCollector` (structural: `incr`,
`observe`, `gauge`).

Stability: the names and signatures above form the public compatibility
contract and follow Semantic Versioning; internal modules (leading underscore
or not exported here) may change. The 0.3.0 ergonomics helpers are documented
separately in [ergonomics.md](ergonomics.md), and the web console / remote
submission surfaces are in [../web-console.md](../web-console.md) and
[../remote-submission.md](../remote-submission.md).
