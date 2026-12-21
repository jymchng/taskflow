<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img src="docs/assets/logo-light.svg" alt="taskflow logo" width="128">
  </picture>
</p>

<h1 align="center">taskflow</h1>

<p align="center">
  <a href="https://github.com/jymchng/taskflow/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/jymchng/taskflow/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/jymchng/taskflow/releases"><img alt="Release" src="https://img.shields.io/github/v/release/jymchng/taskflow?include_prereleases&amp;sort=semver"></a>
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-green"></a>
  <a href="pyproject.toml"><img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&amp;logoColor=white"></a>
  <a href="pyproject.toml"><img alt="Python 3.12 to 3.15" src="https://img.shields.io/badge/python-3.12%20--%203.15-3776AB?logo=python&amp;logoColor=white"></a>
  <a href="docs/development/testing.md"><img alt="mypy strict" src="https://img.shields.io/badge/mypy-strict-blue"></a>
  <a href="docs/development/testing.md"><img alt="Code style: ruff" src="https://img.shields.io/badge/code%20style-ruff-000000"></a>
  <a href="docs/development/testing.md"><img alt="pytest" src="https://img.shields.io/badge/tests-pytest-0A9EDC?logo=pytest&amp;logoColor=white"></a>
  <a href="docs/architecture/overview.md"><img alt="asyncio" src="https://img.shields.io/badge/built%20for-asyncio-3776AB"></a>
  <a href="pyproject.toml"><img alt="Zero-dependency core" src="https://img.shields.io/badge/core-zero%20dependencies-2E8B57"></a>
  <a href="docs/backends/"><img alt="Backends" src="https://img.shields.io/badge/backends-memory%20%7C%20sqlite%20%7C%20redis%20%7C%20postgres-4B8BBE"></a>
  <a href="docs/guides/workflows.md"><img alt="Workflows" src="https://img.shields.io/badge/workflows-DAG%20%2B%20saga-8B5CF6"></a>
  <a href="docs/guides/events.md"><img alt="Events" src="https://img.shields.io/badge/events-durable%20log-F59E0B"></a>
  <a href="docs/deployment/docker.md"><img alt="Deploy" src="https://img.shields.io/badge/deploy-docker%20%7C%20k8s%20%7C%20systemd-2496ED"></a>
  <a href="docs/"><img alt="Docs" src="https://img.shields.io/badge/docs-extensive-blue"></a>
  <a href="https://github.com/jymchng/taskflow/stargazers"><img alt="GitHub stars" src="https://img.shields.io/github/stars/jymchng/taskflow?style=flat&amp;logo=github"></a>
  <a href="https://github.com/jymchng/taskflow/forks"><img alt="GitHub forks" src="https://img.shields.io/github/forks/jymchng/taskflow?style=flat&amp;logo=github"></a>
  <a href="https://github.com/jymchng/taskflow/issues"><img alt="GitHub issues" src="https://img.shields.io/github/issues/jymchng/taskflow?logo=github"></a>
  <a href="https://github.com/jymchng/taskflow/pulls"><img alt="GitHub pull requests" src="https://img.shields.io/github/issues-pr/jymchng/taskflow?logo=github"></a>
  <a href="https://github.com/jymchng/taskflow/graphs/contributors"><img alt="Contributors" src="https://img.shields.io/github/contributors/jymchng/taskflow?logo=github"></a>
  <a href="https://github.com/jymchng/taskflow/commits/main"><img alt="Last commit" src="https://img.shields.io/github/last-commit/jymchng/taskflow?logo=github"></a>
  <a href="https://github.com/jymchng/taskflow/graphs/commit-activity"><img alt="Commit activity" src="https://img.shields.io/github/commit-activity/m/jymchng/taskflow"></a>
  <a href="https://github.com/jymchng/taskflow"><img alt="Repo size" src="https://img.shields.io/github/repo-size/jymchng/taskflow"></a>
</p>

**taskflow** is a production-grade, backend-agnostic Python task scheduling and
execution framework. Define tasks once, run them on in-process memory, SQLite,
Redis, or PostgreSQL — without changing application code.

It combines the usability of APScheduler, the distributed execution of Celery
and Dramatiq, the simplicity of RQ, and selected workflow orchestration ideas
from Temporal — built on a modern, async-first, modular architecture, and **not**
as a wrapper around any existing task queue.

## What's new in 0.2.0

The Advanced Features enhancement (see [docs/phase0-report.md](docs/phase0-report.md)
and [docs/acceptance.md](docs/acceptance.md)) adds, on top of the 0.1.0 base:

- **Scheduling reliability** — schedule revisions that invalidate stale
  advancements, overlap policies (`forbid` / `queue` / `coalesce` / `replace`),
  composite and event-driven triggers, interval jitter and aligned grids,
  schedule lifecycle ops (clone/disable/expire/recalculate), fire-time preview,
  lease-based outbox dispatching with crash recovery, and an injectable clock.
- **Advanced execution** — execution profiles and resource requirements routed
  by worker capabilities, queue-wait deadlines, soft timeouts, opt-in durable
  checkpoints, and autoscaling signals.
- **Reliability** — circuit breakers, poison-message detection, classified
  dead letters with retry-with-modified-args/archive/export, and an append-only
  audit log for every manual intervention.
- **Workflows** — saga compensation (reverse order, persisted), suspension on
  external events with resume, failed-node retry, map fan-out/fan-in, recorded
  definition versions, and a serializable DAG view.
- **Events** — a durable, routed, replayable application event log with
  dead-lettering and deduplication.
- **Administration & security** — RBAC-guarded `AdminAPI`, tenant scoping,
  payload redaction, diagnostics and autoscaling APIs, and an extended CLI.

## Key features

- **Backend agnostic** — swap `MemoryQueue` → `RedisQueue`, `SQLitePersistence` →
  `PostgresPersistence` without touching task definitions or business logic.
- **Async-first** — native asyncio execution; sync functions automatically run
  off-loop (threads) or in process pools; graceful shutdown throughout.
- **Scheduling engine** — one-shot, interval (fixed-rate and fixed-delay),
  five-field cron with timezone/DST handling, and pluggable calendar rules
  (weekdays, first/last day of month, nth weekday, explicit dates).
- **Reliability** — atomic task claiming, visibility leases with renewal,
  fencing tokens, crash recovery, at-least-once delivery, idempotency keys,
  dead-letter queue, transactional outbox, misfire policies.
- **Execution control** — retries (fixed/linear/exponential/jitter/custom),
  timeouts, cooperative cancellation, task/queue/global concurrency limits,
  rate limiting (fixed-window, sliding-window, token bucket).
- **Extensibility** — every subsystem (queues, persistence, results,
  coordination, executors, serializers, middleware, routing) is a protocol with
  a documented conformance suite for third-party backends.
- **Observability** — structured logging, metrics collector (+ optional
  Prometheus), OpenTelemetry tracing hooks, health/readiness checks.
- **Operational tooling** — CLI for workers, schedulers, inspection, and health;
  Docker Compose, systemd and Kubernetes deployment assets.
- **Zero-dependency core** — the base install uses only the standard library;
  every integration (redis, psycopg, croniter, pydantic, prometheus,
  opentelemetry) is an optional extra.

## Installation

```bash
pip install taskflow                  # zero-dependency core (memory + sqlite)
pip install "taskflow[redis]"         # distributed queueing
pip install "taskflow[postgres]"      # transactional persistence
pip install "taskflow[cron]"          # extended (6-field) cron syntax
pip install "taskflow[all]"           # everything
```

Requires Python 3.12+.

## Quick start

```python
import asyncio
from taskflow import Scheduler, task

@task()
async def send_email(user_id: int) -> dict:
    print(f"Sending email to {user_id}")
    return {"user_id": user_id, "sent": True}

async def main() -> None:
    scheduler = Scheduler()          # in-memory backends; zero configuration
    await scheduler.start()

    handle = await scheduler.enqueue(send_email, user_id=123)
    print(await handle.result())     # {"user_id": 123, "sent": True}

    await scheduler.stop()

asyncio.run(main())
```

The same task, executed by distributed workers:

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

Run a worker process (separate from the app):

```bash
taskflow --config taskflow.toml worker start --app myapp.tasks --queues default,reports
```

## Scheduling

```python
from datetime import datetime
from taskflow import schedule

# Decorators attach schedule specs, created on scheduler.start()
@schedule(cron="0 */6 * * *", timezone="Asia/Singapore")
async def periodic_cleanup(): ...

@schedule(every=300.0)
async def poll_api(): ...

# Programmatic API
schedule = await scheduler.schedule_interval(report_task, every=60.0, max_runs=10)
cron     = await scheduler.schedule_cron(nightly_task, cron="0 2 * * *", timezone="UTC")
handle   = await scheduler.schedule_once(report_task, run_at=datetime(...), report_id=1)
handle   = await scheduler.enqueue_at(report_task, at=datetime(...), report_id=2)

await schedule.pause()
await schedule.resume()
```

Persisted schedules survive restarts; missed executions follow configurable
misfire policies (`skip`, `fire_once`, `fire_latest`, `fire_all` with a
catch-up limit).

## Reliability semantics

- Delivery is **at-least-once**: a task is acknowledged only after its result
  is durably persisted. Exactly-once execution is *not* claimed — use
  `idempotency_key=` for business-level deduplication (atomic where the
  backend allows it).
- Claims carry **leases with renewal**; crashed workers' tasks are recovered
  and redelivered.
- **Fencing tokens** reject writes from stale workers that lost ownership.
- Full details: [docs/architecture/guarantees.md](docs/architecture/guarantees.md).

## Supported backends

| Backend    | Queue | Persistence | Results | Coordination | Distributed | Durable |
|------------|:-----:|:-----------:|:-------:|:------------:|:-----------:|:-------:|
| Memory     | ✓     | ✓           | ✓       | ✓            | ✗           | ✗       |
| SQLite     | ✓     | ✓           | ✓       | ✓            | ✓ (1 host)  | ✓       |
| Redis      | ✓     | ✓ (limited queries) | ✓ | ✓       | ✓           | ✓       |
| PostgreSQL | ✓     | ✓           | ✓       | ✓            | ✓           | ✓       |

Planned (design documented, not implemented): RabbitMQ, AWS SQS, Kafka, Google
Cloud Pub/Sub, Kubernetes Jobs, container execution — see
[docs/adr/0006-external-integrations.md](docs/adr/0006-external-integrations.md).

## Architecture overview

```
Application code
        │  @task() / @schedule()  (decorator factories — parentheses required)
        ▼
   Scheduler ──── TaskRegistry ──── Router
        │
   ┌────┴─────────┬──────────────┬─────────────┬──────────────┐
   ▼              ▼              ▼             ▼              ▼
Scheduler     Dispatcher      Worker        Limits        Events/Middleware
Engine         (routing,      (claims,      (concurrency,  (lifecycle hooks,
(cron/interval/ outbox)        leases,       rate limits)   async event bus)
 calendar,                     executors,
 misfires)                     results)
   │              │              │             │
   └──────────────┴──────┬───────┴─────────────┘
                         ▼
        Backend protocols (queue / persistence / results / coordination)
                         ▼
      Memory │ SQLite │ Redis │ PostgreSQL │ your backend
```

Deeper dives: [docs/architecture/](docs/architecture/overview.md) (components),
[lifecycle.md](docs/architecture/lifecycle.md) (state machines),
[backends.md](docs/architecture/backends.md) (protocols & capabilities),
[guarantees.md](docs/architecture/guarantees.md) (delivery semantics).

## Documentation

- [Getting started](docs/getting_started.md)
- [Guides](docs/guides/) — tasks, scheduling, workers, middleware, workflows,
  reliability, custom backends
- [Backend reference](docs/backends/) — per-backend configuration, capabilities
  and limitations
- [Deployment](docs/deployment/) — local, Docker, systemd, Kubernetes, cloud
- [API overview](docs/api/index.md)
- [Development](docs/development/testing.md)

## Development

```bash
pip install -e ".[dev]"
pytest                       # full suite (unit + integration + contract + reliability)
pytest -m perf -s            # benchmarks
ruff check src tests         # lint
mypy src/taskflow            # static types (strict-ish; passes clean)
python -m pytest --cov       # coverage
```

Tooling: `uv` for environments, `nox` sessions (`noxfile.py`), `prek`/pre-commit
(`.pre-commit-config.yaml`).

## License

MIT — see [LICENSE](LICENSE).
