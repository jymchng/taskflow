# Guides: tasks, context and results

## Defining tasks

```python
from taskflow import task
from taskflow.core.context import TaskContext

@task(
    name="reports.generate",     # unique; defaults to module.qualname
    queue="reports",             # pins a queue (routing may override)
    retries=3,                   # total attempts = retries + 1
    retry_backoff="exponential", # fixed | linear | exponential
    retry_initial_delay=1.0,
    retry_max_delay=300.0,
    retry_jitter=True,
    timeout=300,                 # seconds; None = unbounded
    priority=10,                 # higher dispatches first (capability-gated)
    max_concurrency=5,           # simultaneous executions of THIS task
    tags=("billing",),
    description="Generate a billing report",
)
async def generate_report(report_id: int, context: TaskContext) -> dict:
    context.check_cancelled()            # cooperative cancellation
    context.logger.info("generating %s", report_id)
    return {"report_id": report_id}
```

All fields are optional. Every decorator **must be called** — `@task` alone
raises `TypeError` (project convention, PRD 4).

Supported callable kinds (classified deterministically — not just
`inspect.iscoroutinefunction`): async functions, sync functions, callable
objects with sync/async `__call__`, `functools.partial` of any of these, and
functions returning awaitables. Generator functions are rejected at
registration.

## Registration

```python
scheduler.register(generate_report)               # explicit
scheduler.register(other_fn, name="alias.name")   # rename at registration
scheduler.register_module("myapp.tasks")          # every @task() in a module
scheduler.register(fn, replace=True)              # redefine intentionally
```

Duplicate names raise `DuplicateTaskError` unless a replacement strategy is
configured. Registration is synchronous and deterministic (module definition
order).

## Enqueueing

```python
handle = await scheduler.enqueue(generate_report, report_id=1)
handle = await scheduler.enqueue("reports.generate", report_id=1)   # by name
handle = await scheduler.enqueue(generate_report, report_id=1, delay=60)
handle = await scheduler.enqueue(generate_report, report_id=1,
                                 options={"priority": 10, "timeout": 120, "retries": 5})
handle = await scheduler.enqueue(payment, order_id=1, idempotency_key="payment-1")
handle = await scheduler.enqueue(job, correlation_id="order-42", tenant="acme")
```

Reserved option names (`delay`, `options`, `idempotency_key`, `queue`,
`priority`, `timeout`, `retries`, ...) are taskflow's; pass colliding task
arguments positionally or via `options`.

## Handles

```python
await handle.wait(timeout=10)          # → TaskState (terminal)
result = await handle.result(timeout=10)   # value, or raises if the task failed
status = await handle.status()
await handle.cancel()                  # False: runs in another process, or finished
info = await handle.info()             # dict snapshot for admin display
```

`handle.cancel()` cancels a task that has not started yet, from any process. A
running task is only asked to stop, and only by the process that runs it: there
it returns `True`, and `handle.wait()` tells how the task ended. In any other
process it returns `False`, and the task runs on.

If the task raised, `handle.result()` raises `TaskExecutionError` with the
original type name (`exc_type_name`), message and `traceback`. It raises
`TaskCancelledError` for a cancelled task, `TaskTimeoutError` for one that
exceeded its own timeout, and `TimeoutError` when the `timeout` you passed ends
first.

## TaskContext

Declared via a parameter named `context` (or annotated `TaskContext`) —
injected automatically; do not pass it yourself. Also available anywhere in
the call chain via `taskflow.get_current_context()`.

Fields: `task_id`, `task_name`, `invocation_id`, `execution_id`, `attempt`,
`queue`, `worker_id`, `scheduled_time`, `started_time`, `deadline`,
`remaining_time`, `correlation_id`, `parent_task_id`, `workflow_id`, `tenant`,
`metadata`, `logger` (adapter with task fields pre-bound), and cooperative
cancellation (`is_cancelled()`, `check_cancelled()`, `wait_cancelled()`).

## Sync and CPU-bound tasks

```python
@task()                                  # sync → runs in a thread automatically
def parse_file(path: str): ...

@task(execution_mode="process")          # explicit CPU-bound mode
def crunch(numbers: list[int]): ...
```

Blocking code never runs on the event loop. Process mode requires
module-level, picklable tasks and does not support `TaskContext` injection.
A child process that dies (killed, out of memory, `os._exit`) fails only the
attempt it was running; that attempt follows the task's retry policy, and other
process tasks carry on. The next attempt gets a new child. If the operating
system kills children under memory pressure, lower the executor's concurrency:
retries alone will only repeat the crash.
Timeouts for thread/process tasks mark the attempt `timed_out` but cannot
kill the worker thread — see
[architecture/guarantees.md](../architecture/guarantees.md#timeouts-and-termination).

## Secrets

```python
from taskflow import SecretRef

await scheduler.enqueue(send_report, api_key=SecretRef("env:REPORT_API_KEY"))
```

`SecretRef` persists only the reference string, renders `***` in logs/reprs,
and offers `resolve()` for `env:` style references. Sensitive-looking keys are
redacted by `taskflow.secrets.redact_mapping` for application logging.

## Arguments from untrusted sources

taskflow marks values that JSON has no form for with a `__tf` key when it stores
them. A dict of yours that has such a key, for example from a request body, is
stored as data and reaches the task unchanged; it is never decoded as a type.
Validate its content in the task as usual.

## Arguments that can no longer be read

Enum, dataclass and pydantic arguments are stored with the path of their class.
If a process cannot import it (the class was renamed, or a dashboard runs without
the application code), the record is still returned, and `arguments_error` on the
invocation or schedule says why. Only the affected values are replaced, by
`taskflow.core.unreadable.UnreadableValue`. Saving the record again keeps their
stored form.

A worker never calls a task with such a value. The attempt fails with
`DeserializationError` and follows the task's retry policy, so another worker may
still run it. After the last attempt the task is dead-lettered. Make the class
importable again and retry it, or replace the argument:
`scheduler.retry_dead_letter(id, kwargs_override={...})`.


## Payload size limit

`SchedulerConfig.payload_max_bytes` (default `1000000`) bounds the serialized
arguments of one task. Everything that creates new work checks it:

| Path | When the arguments are too large |
|---|---|
| `enqueue`, `enqueue_at`, `schedule_*`, `clone_schedule` | raises `PayloadTooLargeError`; nothing is stored |
| `run_workflow`, `add_workflow_step` | the same, for every argument known in advance |
| Workflow step fed by a previous result or an event | the step fails with that error, and `on_failure` applies |
| Fire of a stored schedule | a `FAILED` run with that error; the schedule moves on to its next fire |
| Dead-letter retry whose `kwargs_override` grows the payload | raises; the dead letter stays |
| Web console API | `422` with code `payload_too_large` |

Lowering the limit does not affect work accepted before: automatic and manual
retries, dead-letter retries, `schedule_once` runs, workflow node retries and
compensations still run. A refused schedule fire can be retried after raising
the limit. For large inputs, pass a reference such as a file path or object key.
