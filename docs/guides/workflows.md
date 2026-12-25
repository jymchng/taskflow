# Guides: workflows

Workflows coordinate related tasks with dependencies (PRD 13). Coordination
state is persisted per backend; delivery of member tasks is at-least-once.
Durable execution across scheduler crashes is **planned** (ADR 0006) — this
release provides orchestration, not a durable-execution engine.

## Sequential

```python
from taskflow import Workflow

workflow = Workflow(
    name="order-flow",
    steps=[create_order, charge_payment, send_confirmation],
)

handle = await scheduler.run_workflow(workflow, order_id=123)
status = await handle.wait(timeout=60)
```

Sequential steps chain implicitly (documented chaining rule):

- a step with **one** dependency and no declared args receives that parent's
  return value as its first argument;
- a step with **multiple** dependencies (a join) and no declared args receives
  the ordered list of all parent results;
- a `map_over` parent's result is the list of its members' results in item
  order (`[]` for an empty collection, which succeeds without running anything);
- a `wait_for_event` parent's result is the event payload, which is `{}` for an
  event emitted without one; a manual resume has no result;
- entry steps without declared args receive the workflow inputs
  (`run_workflow(workflow, **inputs)`).

## Parallel groups

```python
from taskflow.workflow import ParallelGroup, Step

workflow = Workflow(steps=[
    create_order,
    ParallelGroup([charge_payment, audit]),
    send_confirmation,       # waits for BOTH group members
])
```

## Explicit dependencies

```python
workflow = Workflow(steps=[
    Step(task=create_order,  name="order", args=(1,)),
    Step(task=charge_payment, name="pay", depends_on=("order",), args=(1,)),
    Step(task=notify,         name="notify", depends_on=("pay", "order"),
         condition="all_success"),      # or "any_success"
])
```

Dependencies are validated at construction: unknown references and cycles
raise `ConfigurationError` immediately.

## Adding steps at runtime

A workflow that is still running (or suspended) accepts new steps (WF-009):

```python
handle = await scheduler.run_workflow(workflow)
added = await handle.add_step(
    Step(task=send_receipt, name="receipt", depends_on=("charge",))
)
# equivalently: await scheduler.add_workflow_step(handle.id, step)
```

- The step is validated against the whole graph before anything is persisted:
  duplicate names, dependencies on unknown steps and cycles raise
  `ConfigurationError` and leave the workflow untouched.
- A step without `depends_on` is appended after the current last step; it
  becomes an entry step when the definition is empty.
- Terminal workflows reject the addition (`False`). A suspended workflow
  records the step and runs it once it resumes.
- Only appending is supported: existing steps cannot be edited or removed.
  `scheduler.workflow_graph(handle.id)` shows the added node and its edges.

## Failure handling

- Default (`on_failure="fail_workflow"`): the workflow fails immediately;
  running steps are cancelled and pending steps skipped.
- `Step(task=..., on_failure="continue")`: the step's failure is recorded but
  dependents follow their normal conditions (a failed dependency under
  `all_success` causes the dependent to be *skipped*, not run).

Workflow status: `running → completed | failed | cancelled`, persisted with
per-step statuses (`pending/running/succeeded/failed/cancelled/skipped`),
invocation ids and errors.

## Inspection and cancellation

```python
handle = await scheduler.run_workflow(workflow, order_id=1)
print(handle.id)

state = await handle.status()      # full persisted document
steps = await handle.steps()       # per-step statuses
final = await handle.wait(timeout=60)
await handle.cancel()              # cancels running steps, marks cancelled
```

Workflow history is queryable: `scheduler.get_workflow(handle.id)` and
`scheduler.list_workflows(status=...)`, which returns the newest first.

## Compensation, suspension and retry (0.2.0+)

Beyond the sequential/parallel/DAG basics above, workflows support:

```python
from taskflow import Workflow, Step

# Saga: on failure, run compensations in reverse completion order.
workflow = Workflow(steps=[
    Step(task=reserve_stock, name="stock", compensation=release_stock),
    Step(task=charge,       name="charge", compensation=refund,
         depends_on=("stock",)),
])

# Suspend on an external event: the workflow parks, no worker is occupied.
# When the event arrives, approve(payload) runs. After a day it fails instead.
workflow = Workflow(steps=[
    Step(task=approve, wait_for_event="approval.received", wait_timeout=86400),
])

# Map fan-out/fan-in: one invocation per item, ordered results joined.
workflow = Workflow(steps=[Step(task=resize, map_over=[640, 1280, 1920])])
```

- **Saga compensation** is persisted; compensations run strictly in reverse
  completion order and record `compensated` or `compensation_failed` per step.
- **Suspension** also applies to an entry step: the workflow parks right after
  it starts. The whole workflow is suspended, so parallel siblings that are not
  running yet start after the resume. It resumes when the awaited application
  event is emitted or an operator calls
  `await scheduler.resume_workflow(workflow_id)`. See [wait steps](#wait-steps).
- **Failed-node retry** (`scheduler.retry_workflow(id)` or `handle.retry()`)
  resets failed/skipped nodes without re-running successes.
- **Versioning** records the workflow definition version on every execution;
  `scheduler.workflow_graph(id)` returns a serializable DAG view (the CLI
  renders it as ASCII with `taskflow workflow graph <id>`, and the web console
  draws it at `/workflows/<id>`).

### Value types

Inputs, step arguments, map items, compensation arguments and event payloads
keep their types on every backend: datetimes, tuples, sets, bytes, `Decimal`,
`UUID`, `SecretRef`, non-finite floats, enums, dataclasses and pydantic models,
also nested. The limits are those of the default JSON serializer: string and
integer enums become plain values, dict keys must be strings (others become
strings), and other objects are stored as text. The memory backend stores no
JSON and therefore keeps even those. On PostgreSQL, `emit_event` rejects payloads
with `nan` or infinity, because its event log cannot store them.

The stored document holds the plain JSON earlier versions wrote, plus a `typed`
list for the values plain JSON cannot represent. Documents of earlier versions
load as before, with the values already turned into strings and lists.

During a rolling upgrade, older instances read the plain values, as they always
did, and carry the typed ones along, so a step enqueued by an older instance
still gets strings and lists while one enqueued by an upgraded instance gets the
real types. If a process cannot import an enum or model class, or the
class no longer accepts the stored value, it sees the plain value and logs a
warning; the typed copy is kept for the others.

### Wait steps

**With or without a task.** Without a task, the event payload is the step's
result. With a task (or `map_over`), the step behaves like a wait step followed
by that task: once the event arrives the task runs, and its return value is the
step's result. A task without declared args receives the payload as its only
argument, not its parents' results; after a manual resume it receives nothing.
Retrying a failed task does not wait for the event again.

**Timeout.** `wait_timeout` is in seconds and counts from the moment the step
starts waiting. When it passes, the step fails with a "timed out" error and
`on_failure` applies as for any failed step, including compensation. An event
emitted later does not count, but a manual resume that comes before the timeout
is applied still does. The engine applies timeouts every `cleanup_interval`
(60 s), to up to 100 suspended workflows per pass, so expect a delay of about a
minute, more with hundreds of suspended workflows. Emitting
any application event also applies the timeouts that have passed. Retrying the workflow waits again with a new timeout.

**Several waits.** While the workflow is suspended:

- an event reaches every step that is currently waiting for it;
- if no step waits for it yet, it is kept for the first later step that will.
  One event is kept per step; further ones are ignored;
- two consecutive waits for the same event type need two events.

Events emitted while the workflow is running are not kept. Every workflow that
is suspended when the event is emitted gets it, however many there are;
`emit_event` returns when all have been served. If one resumes for another
reason in the meantime, the event is kept for its next step that waits for it.
A manual resume ends
one wait, the one shown in `state["waiting_on"]`. Events are matched by type
only, so an event reaches every suspended workflow with a step for that type.

**Workflows suspended by 0.3.0 or earlier** follow the same rules when they
resume. In particular, a waiting step's task now runs, and a `wait_timeout`
starts counting when the upgraded engine first sees the workflow. Upgrade all
schedulers and workers together: an older process does not know that a step's
event has already arrived and can suspend the workflow again.

## Honest scope

- Member tasks follow normal at-least-once delivery; make steps idempotent
  (or use idempotency keys) exactly as with standalone tasks.
- A scheduler crash mid-advance is recovered by the next step-completion event
  or by the engine's periodic recovery, usually within two minutes. The same
  recovery finalizes workflows whose steps all finished while no scheduler was
  running. See [guarantees](../architecture/guarantees.md#workflow-transitions).
- Runtime step mutation is append-only: steps can be added to a live workflow
  (WF-009), but existing steps cannot be edited or removed.
- Not supported: DAG conditional branching beyond step conditions, and durable
  execution that survives without a running scheduler. Human-in-the-loop steps
  are modelled with `wait_for_event`.
