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
`taskflow events replay [--type T] [--dry-run]`.

## Event-triggered schedules

Schedules can be driven by events instead of time:

```python
from taskflow import schedule

@schedule(on_event="customer.created", overlap_policy="forbid")
async def provision_workspace(): ...
```

Event schedules are never time-claimed (`next_run_at` stays `None`); the
engine fires them when a matching event is emitted, honoring their misfire
and overlap settings with the event's arrival time as the fire time.

## Workflow suspension (PRD 6.6)

A workflow step that declares `wait_for_event="approval.received"` suspends
the whole workflow — state is persisted and no worker is occupied — until the
event is emitted (payload becomes the step's result for downstream chaining)
or an operator calls `await scheduler.resume_workflow(workflow_id)`.

## Internal lifecycle events

Framework events (`TaskSucceeded`, `WorkerLost`, `ScheduleFired`, ...) remain
on the in-process bus:

```python
def on_success(event) -> None: ...
scheduler.on(TaskSucceeded, on_success)
```

They are notifications, not durable records; use the application event layer
when you need persistence, routing, dedup or replay.
