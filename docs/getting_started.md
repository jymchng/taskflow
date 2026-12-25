# Getting started

## Requirements

- Python 3.12–3.15
- Optional: Redis 6+ (`aiotaskflow[redis]`), PostgreSQL 14+ (`aiotaskflow[postgres]`),
  FastAPI + uvicorn for the web console (`aiotaskflow[web]`)

## Install

```bash
pip install -e .                     # core: memory + SQLite, no dependencies
pip install -e ".[all]"              # every runtime integration
pip install -e ".[web]"              # web console / remote submission API
pip install -e ".[dev]"              # tests, linting, type checking
```

These commands need a checkout; see [installation.md](installation.md#pip--uv) to
install a release with pip. The package is named `aiotaskflow`, because `taskflow`
on PyPI is an unrelated project. The full extras list (`cron`, `redis`,
`postgres`, `sqlite`, `yaml`, `pydantic`, `metrics`, `tracing`, `web`, `all`,
`dev`) is in [pyproject.toml](../pyproject.toml).

## Your first task (in-process)

```python
import asyncio
from taskflow import Scheduler, task

@task()
async def greet(name: str) -> str:
    return f"Hello, {name}!"

async def main() -> None:
    scheduler = Scheduler()
    scheduler.register(greet)
    await scheduler.start()

    handle = await scheduler.enqueue(greet, name="world")
    print(await handle.result())          # Hello, world!

    await scheduler.stop()

asyncio.run(main())
```

What happens:

1. `@task()` attaches a `TaskDefinition` (name defaults to
   `module.qualname`). Registration happens via `scheduler.register` — either
   explicitly or through `register_module`.
2. `enqueue` creates a persisted invocation, routes it (default queue), and
   hands it to the queue backend.
3. The built-in worker executes it on the event loop and stores the result.
4. `handle.result()` waits for completion. If the task failed, it raises
   `TaskExecutionError`.

> In-process execution is a development convenience. For production, run a
> separate worker process (below) so crashes and deployments do not take your
> app down.

## Scheduling

```python
from datetime import UTC, datetime, timedelta
from taskflow import schedule

@schedule(every=60.0)
async def heartbeat(): ...

@schedule(cron="0 3 * * *", timezone="Asia/Singapore")
async def nightly(): ...

scheduler.register(heartbeat)     # explicit; start() creates or updates schedules
scheduler.register(nightly)

await scheduler.schedule_once(task_fn, run_at=datetime.now(UTC) + timedelta(hours=1), x=1)
await scheduler.schedule_interval(task_fn, every=30.0, max_runs=5)
```

## Distributed execution (SQLite, no services)

```bash
# app.py — the application process
```

```python
from taskflow import Scheduler
from taskflow.backends.sqlite import (
    SQLiteQueue, SQLitePersistence, SQLiteResultStore, SQLiteCoordination,
)
import myapp.tasks  # module with @task() definitions

scheduler = Scheduler(
    queue=SQLiteQueue("app.sqlite3"),
    persistence=SQLitePersistence("app.sqlite3"),
    results=SQLiteResultStore("app.sqlite3"),
    coordination=SQLiteCoordination("app.sqlite3"),
)
scheduler.register_module("myapp.tasks")
await scheduler.start()
handle = await scheduler.enqueue("myapp.tasks.heavy_job", item_id=42)
```

```bash
# a separate worker process, sharing the same SQLite file
taskflow --config taskflow.toml worker start --app myapp.tasks --queues default
```

with `taskflow.toml`:

```toml
[taskflow]
backend = "sqlite"
sqlite_path = "app.sqlite3"
```

## Redis + PostgreSQL (production-style)

```python
from taskflow import Scheduler
from taskflow.backends.redis import RedisQueue
from taskflow.backends.postgres import PostgresPersistence, PostgresResultStore

scheduler = Scheduler(
    queue=RedisQueue("redis://localhost:6379/0"),
    persistence=PostgresPersistence("postgresql://localhost/taskflow"),
    results=PostgresResultStore("postgresql://localhost/taskflow"),
)
```

## Local execution vs workers

| Mode | How | Use when |
|---|---|---|
| In-process | `Scheduler()` default backends + built-in worker | scripts, tests, prototypes |
| Separate worker | `taskflow worker start` + shared backends | production, scaling, isolation |

The task code is identical in both modes — only the infrastructure wiring
differs (that is the point of backend agnosticism).

## Next steps

- [Guides: tasks & context](guides/tasks.md)
- [Guides: scheduling](guides/scheduling.md)
- [Guides: workers](guides/workers.md)
- [Guides: reliability](guides/reliability.md)
- [Web console](web-console.md) and [remote submission](remote-submission.md) —
  run the FastAPI admin API, the React console, and submit tasks over HTTP.
- [Architecture: guarantees](architecture/guarantees.md) — read before relying
  on delivery semantics in production.
