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
`scheduler.list_workflows(status=...)`.

## Honest scope

- Member tasks follow normal at-least-once delivery; make steps idempotent
  (or use idempotency keys) exactly as with standalone tasks.
- A scheduler crash mid-advance is recovered by the next step-completion
  event; workflows whose steps all finished while no scheduler was running are
  finalized on the next advance trigger.
- Planned (not in this release): DAG conditional branching, compensation /
  saga patterns, durable execution, human-in-the-loop steps.
