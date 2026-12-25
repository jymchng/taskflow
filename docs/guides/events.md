# Application events guide

The application event engine (PRD 7) is a durable, routed, replayable event
layer on top of the persistence backends — distinct from the best-effort
internal lifecycle bus (`scheduler.on(...)`), which never touches durable
state.

## Emitting events

```python
await scheduler.emit_event(
    "customer.created",
    {"customer_id": 42, "plan": "pro"},
    tenant="acme",                       # optional tenant scoping
    correlation_id="signup-flow-9",      # optional tracing linkage
)
```

Emission does three things, in order:

1. **Persist** the event in the backend's append-only event log (memory,
   SQLite, Redis and PostgreSQL all implement it).
2. **Fire matching `EventTrigger` schedules** through the scheduling engine.
3. **Dispatch to handlers** registered for the event type.

## Handling events

```python
from taskflow import ApplicationEvent, event_handler

@event_handler("customer.created", dedup=True, retries=2)
async def send_welcome(event: ApplicationEvent) -> None:
    await newsletter.subscribe(event.payload["customer_id"])
```

Decorators are factories — `@event_handler("...")` with parentheses is
mandatory. Register handlers with `scheduler.register(fn)` or
`scheduler.register_module(module)`; explicit registration
(`scheduler.event_engine.register(fn)`) also works.

Matching rules: exact type, `prefix.*` wildcard (`customer.*` matches
`customer.created` but not `customer`), or a full `fnmatch` glob.

Delivery semantics (EVT-002):

| Aspect | Behavior |
|---|---|
| Delivery | at-least-once; a redelivered event may reach a handler twice |
| Retries | `retries=N` with bounded exponential backoff between attempts |
| Dead letter | exhausted handlers mark the event `dead_letter` with the error (EVT-006) |
| Dedup | `dedup=True` handlers process each event id at most once per consumer (EVT-005) |
| Ordering | per-emitter in emission order; not guaranteed across processes |

A dedup consumer is identified by the handler's `name`, or by its event type
when it has none. This identity is stored with every consumed event, so keep it
stable. Two different dedup handlers with the same event type and identity are
rejected at registration with `ConfigurationError`, because only one of them
would run:

```python
@event_handler("order.paid", dedup=True, name="receipt")
async def send_receipt(event): ...

@event_handler("order.paid", dedup=True, name="ledger")
async def update_ledger(event): ...
```

When you add a second handler, leave the existing one unnamed or name it after
the event type; a new name would let it process old events again on replay.
Give handlers names too when several services share one backend: registration
only sees the handlers of its own process.

## Inspecting and replaying

```python
page = await scheduler.event_engine.list_events(event_type="order.placed")
dead = await scheduler.event_engine.list_events(dead_letter=True)

# Dry run first: what would replay, and to which handlers?
plan = await scheduler.event_engine.replay(event_type="order.placed", dry_run=True)

# Replay (audited, EVT-004); optionally into an isolated consumer so dedup
# bookkeeping does not suppress redelivery:
await scheduler.event_engine.replay(
    event_type="order.placed",
    destination="recovery-run-7",
)
```

CLI: `taskflow events list [--type T] [--dead]` and
`taskflow events replay --app myapp.tasks [--type T] [--dry-run]`, where the
`--app` module holds the handlers.

## Event-triggered schedules

Schedules can be driven by events instead of time:

```python
from taskflow import schedule

@schedule(on_event="customer.created", overlap_policy="forbid")
async def provision_workspace(): ...
```

Event schedules are never time-claimed (`next_run_at` stays `None`); the
engine fires them when a matching event is emitted, with the event's arrival
time as the fire time. Events before `start_at` are ignored, and the first event
after `end_at` completes the schedule without a run.

`max_runs` is never exceeded, however many events arrive at once: a run is
counted before it is dispatched, so one whose dispatch fails still counts.

While a run is active, `overlap_policy` `forbid` and `coalesce` drop the event,
without counting a run, and `replace` cancels the active run first. `queue` is
refused with a `ConfigurationError`: it keeps a fire due, and an event has no due
time. Several schedulers need a shared `coordination` backend for this, or
events that arrive at the same moment can each start a run.

## Workflow suspension (PRD 6.6)

A workflow step that declares `wait_for_event="approval.received"` suspends
the whole workflow — state is persisted and no worker is occupied — until the
event is emitted or an operator calls
`await scheduler.resume_workflow(workflow_id)`. The payload becomes the step's
result, or the argument of its task if it has one. See
[wait steps](workflows.md#wait-steps) for timeouts and several waits.

## Internal lifecycle events

Framework events (`TaskSucceeded`, `WorkerLost`, `ScheduleFired`, ...) remain
on the in-process bus:

```python
def on_success(event) -> None: ...

scheduler.on(TaskSucceeded, on_success)
```

They are notifications, not durable records; use the application event layer
when you need persistence, routing, dedup or replay.

## In-process subscription API

Every lifecycle notification goes through one `EventBus` owned by the
scheduler (`scheduler.events`). `scheduler.subscribe(...)` is the public way to
listen; it is synchronous to register, supports sync and async listeners, and
never lets a listener affect task execution.

```python
from taskflow import Scheduler, task
from taskflow.events import TaskSucceeded

scheduler = Scheduler()


def on_success(event: TaskSucceeded) -> None:
    print("finished", event.task_name, event.duration)


subscription = scheduler.subscribe(on_success, TaskSucceeded)
subscription.unsubscribe()  # or just call subscription()
```

### Matching: exact types, wildcards, filters

Events carry a dotted `topic` derived from their class name
(`TaskSucceeded` -> `task.succeeded`, `WorkflowStepStarted` ->
`workflow.step.started`).

```python
# One exact event type
scheduler.subscribe(handle_success, TaskSucceeded)

# Wildcard over topics: task.*, worker.*, workflow.step.*, schedule.*, or *
scheduler.subscribe(log_event, "task.*")

# Class-name globs work too (e.g. "Task*")
scheduler.subscribe(log_event, "Task*")

# Extra predicate filter (a raising filter is treated as "no match")
scheduler.subscribe(
    only_my_queue,
    "task.*",
    where=lambda event: getattr(event, "queue", None) == "billing",
)
```

### Sync and async listeners

```python
async def alert_oncall(event) -> None:
    await pager.notify(event.worker_id)


scheduler.subscribe(alert_oncall, "worker.lost")
```

Sync listeners run inline during emission. Async listeners are scheduled as
independent tasks: the emitter never waits for them. Use
`scheduler.events.drain()` (or `emit_and_wait`) in tests and shutdown paths.
An event emitted where no event loop is running reaches sync listeners only;
async listeners are skipped with a log warning.

### Unsubscribe and context managers

```python
handle = scheduler.subscribe(log_event, "task.*")

handle.unsubscribe()   # explicit
handle()               # the handle is itself the unsubscribe callable
scheduler.unsubscribe(handle)

with scheduler.subscribe(log_event, "task.*") as scoped:
    await scheduler.enqueue(send_email)
# unsubscribed automatically on exit
```

### Exception isolation

A listener (or filter) that raises is logged and skipped. Other listeners still
run, and the task that emitted the event is unaffected:

```python
def broken(event) -> None:
    raise RuntimeError("boom")


scheduler.subscribe(broken, "task.*")
scheduler.subscribe(log_event, "task.*")  # still delivered
```

### Bounded history and replay

The bus keeps a bounded in-process ring buffer of recent events (default 256,
configurable via `EventBus(history_size=...)`; `0` disables it). A late
subscriber can ask for what it missed:

```python
# Replay every buffered matching event, oldest first
scheduler.subscribe(log_event, "task.*", replay=True)

# ...or just the most recent 5
scheduler.subscribe(log_event, "task.*", replay=5)

# Inspect history without subscribing
recent = scheduler.events.history(pattern="task.*", limit=10)
```

Replay semantics are intentionally modest:

* history is per-process and in-memory, starting when the bus is created;
* only the last `history_size` events are retained;
* replay runs synchronously for sync listeners and schedules async ones;
* replay happens after the listener is registered, so later events are not
  missed;
* it has nothing to do with the durable application-event log - use
  `ApplicationEventEngine.replay` for persisted events.

### Event catalog

| Area | Events |
|---|---|
| Scheduler | `SchedulerStarted`, `SchedulerStopped` |
| Tasks | `TaskEnqueued`, `TaskScheduled`, `TaskClaimed`, `TaskStarted`, `TaskSucceeded`, `TaskFailed`, `TaskRetried`, `TaskCancelled`, `TaskTimedOut`, `TaskSoftTimedOut`, `TaskDeadLettered`, `TaskRegistered` |
| Workers | `WorkerStarted`, `WorkerStopped`, `WorkerLost` |
| Schedules | `ScheduleFired`, `SchedulePaused`, `ScheduleResumed`, `ScheduleDeleted` |
| Workflows | `WorkflowStepStarted`, `WorkflowStepSucceeded`, `WorkflowStepFailed`, `WorkflowStepSkipped`, `WorkflowStepCancelled` |
| Backends | `BackendDisconnected`, `BackendReconnected` |
| Application bridge | `ApplicationEventEmitted` (notification for an event also written to the durable log) |

### Subscriptions vs. the durable application-event log

| | In-process subscription (`scheduler.subscribe`) | Application events (`scheduler.emit_event`) |
|---|---|---|
| Purpose | observe lifecycle notifications | durable, routed domain events |
| Persistence | none (optional bounded memory history) | append-only event log |
| Delivery | best effort, fire-and-forget | at-least-once with retries/dead-letter |
| Replay | bounded in-memory buffer only | persisted log, audited replay |
| Listeners | sync or async callables, wildcards, filters | `@event_handler` specs with dedup/retries |
| Failure impact | isolated and logged | isolated, retried, then dead-lettered |

The two surfaces are bridged: every `scheduler.emit_event(...)` also emits an
`ApplicationEventEmitted` notification on the in-process bus, so a single
subscription can observe both lifecycle and application activity without
duplicating the durable log.

