# Ergonomics API

Small conveniences layered on the existing public API. Nothing here replaces
the core objects: `Scheduler`, `TaskHandle` and `TaskContext` keep their full
surface, and every helper below is additive.

All names are importable from the top-level package:

```python
from taskflow import (
    as_completed, gather, managed, run_task, wait_all,
)
```

## Scoping a scheduler: `managed`

`Scheduler` has an explicit `start()` / `stop()` lifecycle. `managed` turns it
into an async context manager so the stop (including drain and backend close)
always runs:

```python
from taskflow import Scheduler, managed, task

@task()
async def add(a: int, b: int) -> int:
    return a + b

async def main() -> None:
    async with managed(Scheduler()) as scheduler:
        scheduler.register(add)
        handle = await scheduler.enqueue(add, 2, 3)
        print(await handle.result())      # 5
    # scheduler is stopped here, even if the block raised
```

Call `managed()` with no argument to use a default `Scheduler()`:

```python
async with managed() as scheduler:
    ...
```

The `grace` keyword bounds the shutdown drain: `managed(scheduler, grace=5.0)`.

## Enqueue and await: `run_task`

`run_task` combines `scheduler.enqueue(...)` and `handle.result()`:

```python
result = await run_task(scheduler, add, 20, 22)
# 42
```

Positional and keyword arguments plus every enqueue option are forwarded:

```python
result = await run_task(
    scheduler, add, 1, 2,
    queue="default", retries=2, result_timeout=10,
)
```

`result_timeout` bounds only the wait for the result; it is not passed to the
task.

## Fan-in over handles: `gather`

`gather` mirrors `asyncio.gather` but takes `TaskHandle`s and returns results
in the order the handles were given:

```python
h1 = await scheduler.enqueue(add, 1, 2)
h2 = await scheduler.enqueue(add, 10, 20)
assert await gather(h1, h2) == [3, 30]
```

The first failure propagates. Pass `return_exceptions=True` to collect
exceptions in place instead:

```python
from taskflow import TaskExecutionError

results = await gather(ok_handle, failing_handle, return_exceptions=True)
value, error = results          # error is the TaskExecutionError instance
```

## Completion order: `as_completed`

`as_completed` is an async iterator of `(handle, result)` pairs in the order
the invocations settle:

```python
async for handle, value in as_completed(slow, fast):
    print(handle.id, value)      # fast arrives first
```

With `return_exceptions=True` a failed handle yields its exception as the
value; otherwise the first failure is raised and the remaining waits are
cancelled.

## Terminal states: `wait_all`

`wait_all` waits for every handle without raising on failure and returns the
terminal `TaskState` in input order:

```python
from taskflow import TaskState

states = await wait_all(ok_handle, failing_handle)
assert states == [TaskState.SUCCEEDED, TaskState.FAILED]
```

Pass `timeout=` to bound the combined wait.

## Handle conveniences

`TaskHandle` is directly awaitable, so `await handle` is `await
handle.result()`:

```python
value = await scheduler.enqueue(add, 2, 40)

count = await scheduler.enqueue(make_rows).map(len)   # post-process the result
if await handle.done():                               # settled?
    ...
```

`done()` is `True` in the settled states `wait()` returns from: succeeded,
failed, timed out or cancelled.

## Task-context conveniences

`TaskContext` gains structured logging that keeps the attempt identity on the
record, available through `context.log(level, message, **fields)` and the
`debug` / `info` / `warning` / `error` shorthands:

```python
@task()
async def import_rows(context: TaskContext, rows: list[dict]) -> int:
    context.info("import started", rows=len(rows))
    try:
        ...
    except Exception:
        context.error("import failed", rows=len(rows))
        raise
    return len(rows)
```

Records carry a `taskflow` attribute (a dict of context fields merged with the
keyword fields), which handlers can read:

```python
import logging

class ContextFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        print(record.taskflow["task_name"], record.taskflow.get("rows"))
        return True
```

`log_fields()` returns that base payload (task name, ids, attempt, queue,
worker, plus correlation/workflow/tenant/parent ids when set).

Deadline and retry accessors are derived from the existing fields:

```python
context.has_deadline        # deadline is set
context.deadline_exceeded   # deadline is already in the past
context.remaining_time      # seconds left (None without a deadline)
context.elapsed()           # seconds since started_time (None if unknown)
context.is_retry            # attempt > 1 (attempt is 1-based)
```

A child-enqueue helper (`context.enqueue(...)`) is intentionally not offered:
`TaskContext` does not carry a scheduler reference, so child tasks are
enqueued through the scheduler you already hold.
