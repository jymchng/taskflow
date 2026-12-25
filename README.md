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
  <a href="pyproject.toml"><img alt="Python 3.12 to 3.15" src="https://img.shields.io/badge/python-3.12%20--%203.15-3776AB?logo=python&amp;logoColor=white"></a>
  <a href="docs/development/testing.md"><img alt="mypy strict" src="https://img.shields.io/badge/mypy-strict-blue"></a>
  <a href="docs/development/testing.md"><img alt="Code style: ruff" src="https://img.shields.io/badge/code%20style-ruff-000000"></a>
  <a href="docs/development/testing.md"><img alt="pytest" src="https://img.shields.io/badge/tests-pytest-0A9EDC?logo=pytest&amp;logoColor=white"></a>
  <a href="docs/architecture/overview.md"><img alt="asyncio" src="https://img.shields.io/badge/built%20for-asyncio-3776AB"></a>
  <a href="pyproject.toml"><img alt="Zero-dependency core" src="https://img.shields.io/badge/core-zero%20dependencies-2E8B57"></a>
  <a href="docs/backends/memory.md"><img alt="Backends" src="https://img.shields.io/badge/backends-memory%20%7C%20sqlite%20%7C%20redis%20%7C%20postgres-4B8BBE"></a>
  <a href="docs/guides/workflows.md"><img alt="Workflows" src="https://img.shields.io/badge/workflows-DAG%20%2B%20saga-8B5CF6"></a>
  <a href="docs/guides/events.md"><img alt="Events" src="https://img.shields.io/badge/events-durable%20log-F59E0B"></a>
  <a href="docs/deployment/docker.md"><img alt="Deploy" src="https://img.shields.io/badge/deploy-docker%20%7C%20k8s%20%7C%20systemd-2496ED"></a>
  <a href="docs/web-console.md"><img alt="Web console" src="https://img.shields.io/badge/web%20console-React%20%2B%20FastAPI-61DAFB"></a>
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

**taskflow** is a backend-agnostic, async-first Python task scheduling and
execution framework. Define tasks once and run them on in-process memory,
SQLite, Redis or PostgreSQL without changing application code.

It combines the usability of APScheduler, the distributed execution of Celery
and Dramatiq, the simplicity of RQ, and selected workflow orchestration ideas
from Temporal. It is built on a modular, protocol-driven architecture and is
**not** a wrapper around any existing task queue.

## Why taskflow

- **One API, any infrastructure.** Queue, persistence, results and
  coordination are separate protocols. Swap `MemoryQueue` for `RedisQueue`
  or `SQLitePersistence` for `PostgresPersistence` without touching task
  definitions.
- **Async-first, zero-dependency core.** Native asyncio execution; sync
  functions run off-loop in threads or process pools. The base install needs
  only the standard library.
- **Scheduling, queueing, reliability and workflows in one system.** Cron,
  intervals, calendars, composite and event triggers, retries, leases,
  fencing, dead letters, sagas and a durable application-event log are part
  of the same framework rather than separate libraries.
- **Durable by design, honest about limits.** At-least-once delivery with
  fenced writes; exactly-once is explicitly *not* claimed. See
  [guarantees](docs/architecture/guarantees.md).
- **Operable.** A CLI, a FastAPI admin API, and a React web console for
  schedules and runs.

## Release highlights

The current release is **0.4.0** (web console and reliability fixes). It is not
strictly additive: read [docs/upgrading.md](docs/upgrading.md) before upgrading
from 0.3.0. See [CHANGELOG.md](CHANGELOG.md) and
[docs/RELEASES.md](docs/RELEASES.md) for the full history.

- **0.4.0** adds the web console and its API, remote submission
  (`taskflow remote`), notifications, an installer, container images and adaptive
  worker concurrency. It fixes lost, stuck and repeated tasks after crashes and
  with several schedulers or workers.
- **0.3.0** added `taskflow.managed`, `run_task`, `gather`, `as_completed` and
  `wait_all`; made `TaskHandle` awaitable with `done()` and `map()`; added
  `TaskContext` logging/deadline helpers; added `taskflow version`,
  `taskflow doctor`, `taskflow config validate`, `--json` output and
  documented exit codes; added structured error `hint`/`context` and
  aggregated configuration validation; and declared Python 3.14/3.15 support.
  It also landed measured performance work in the memory queue, JSON
  serializer, scheduler engine and worker (numbers are recorded in
  [docs/benchmarks.md](docs/benchmarks.md)).
- **0.2.0** added schedule revisions, overlap policies, composite/event
  triggers, execution profiles, queue-wait deadlines, checkpoints, circuit
  breakers, poison detection, dead-letter management, workflow sagas and
  suspension, application events, RBAC-guarded `AdminAPI` and an extended CLI.

## Key features

- **Backend agnostic** — memory, SQLite, Redis and PostgreSQL implement the
  same queue, persistence, result and coordination protocols.
- **Scheduling engine** — one-shot, interval (fixed-rate and fixed-delay),
  five-field cron with timezone/DST handling, calendar rules, composite
  (AND/OR) and event-driven triggers, jitter, aligned grids, misfire policies,
  overlap policies, revisions and fire-time preview.
- **Reliability** — atomic claims, visibility leases with renewal, fencing
  tokens, crash recovery, at-least-once delivery, idempotency keys,
  transactional outbox, dead letters, poison-message detection and circuit
  breakers.
- **Execution control** — retries (fixed/linear/exponential/jitter/custom),
  timeouts and soft timeouts, cooperative cancellation, task/queue/global
  concurrency limits, rate limiting (fixed window, sliding window, token
  bucket), execution profiles and resource routing.
- **Workflows** — sequential and parallel steps, explicit DAG dependencies,
  conditions, map fan-out/fan-in, saga compensation, suspension on events,
  failed-node retry and versioned definitions.
- **Application events** — a durable, routed, replayable log with
  dead-lettering and consumer deduplication, distinct from the in-process
  lifecycle bus.
- **Observability** — structured logging, an in-memory metrics collector with
  an optional Prometheus adapter, OpenTelemetry tracing hooks and
  health/readiness checks.
- **Operational tooling** — a CLI for workers, schedulers, inspection,
  diagnosis and remote submission; a FastAPI admin API; a Vite/React web
  console; Docker Compose, systemd and Kubernetes assets.
- **Extensibility** — every subsystem is a protocol with a conformance suite,
  plus `taskflow.plugins` entry-point discovery for third-party extensions.

## Installation

Requires **Python 3.12–3.15**. The core has no runtime dependencies.

No Python yet? The installer bootstraps `uv`, fetches a managed Python 3.12
and installs the `taskflow` CLI - no root needed:

```bash
git clone https://github.com/jymchng/taskflow.git && cd taskflow
./scripts/install.sh                 # see --help for flags
```

With a Python 3.12+ environment already set up:

```bash
pip install -e .                     # zero-dependency core (memory + SQLite)
pip install -e ".[redis]"            # Redis queue, coordination and result backends
pip install -e ".[postgres]"         # PostgreSQL persistence and queue backends
pip install -e ".[cron]"             # extended (6-field) cron syntax via croniter
pip install -e ".[yaml]"             # YAML configuration files
pip install -e ".[pydantic]"         # pydantic model serialization
pip install -e ".[metrics]"          # Prometheus metrics exporter
pip install -e ".[tracing]"          # OpenTelemetry tracing
pip install -e ".[web]"              # FastAPI + uvicorn web console / remote API
pip install -e ".[all]"              # every runtime integration
pip install -e ".[dev]"              # tests, linting and type checking
```

`sqlite` is an (empty) extra because SQLite ships with Python.

**The package is named `aiotaskflow`**; you still `import taskflow` and run
`taskflow`. Do not `pip install taskflow`: on PyPI that is OpenStack's unrelated
library. Releases from 0.4.0 on are published there as `aiotaskflow`:
`pip install "aiotaskflow[web]"`. If pip does not find it yet, install the release
from GitHub by its tag:
`pip install "aiotaskflow[web] @ https://github.com/jymchng/taskflow/archive/refs/tags/v0.4.0.tar.gz"`.

The installer's flags, what it puts where, and uninstall steps are documented
in [docs/installation.md](docs/installation.md).

## Quickstart

### In-process scheduler

```python
import asyncio
from taskflow import Scheduler, managed, task

@task()
async def send_email(user_id: int) -> dict:
    print(f"Sending email to {user_id}")
    return {"user_id": user_id, "sent": True}

async def main() -> None:
    async with managed(Scheduler()) as scheduler:   # in-memory backends, zero config
        scheduler.register(send_email)
        handle = await scheduler.enqueue(send_email, user_id=123)
        print(await handle.result())                # {"user_id": 123, "sent": True}

asyncio.run(main())
```

`managed()` is the async-scope helper added in 0.3.0; the explicit
`await scheduler.start()` / `await scheduler.stop()` pair works too (see
[docs/api/ergonomics.md](docs/api/ergonomics.md)).

### Distributed worker

Point the app and a separate worker process at shared backends:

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

```python
# worker.py, run as its own process(es)
import asyncio

from taskflow import Worker


async def main() -> None:
    scheduler.register_module("myapp.tasks")
    await scheduler.start()
    try:
        await Worker(scheduler=scheduler, queues=("default", "reports")).run()
    finally:
        await scheduler.stop()


asyncio.run(main())
```

Pass `config=SchedulerConfig(builtin_worker=False)` to the application's and
the worker's `Scheduler` so only `Worker` executes tasks. With SQLite, the CLI
runs the worker for you:

```bash
taskflow --config taskflow.toml worker start --app myapp.tasks --queues default,reports
```

### Remote submission

A producer can submit tasks over HTTP to a running web console backend
without holding a database handle:

```bash
taskflow remote submit reports.nightly --url http://127.0.0.1:8000 \
  --arg 2026-12-21 --kwargs-json '{"format": "pdf"}' --idempotency-key nightly-1
taskflow remote status <submission-id> --url http://127.0.0.1:8000
taskflow remote list --status failed --url http://127.0.0.1:8000
taskflow remote cancel <submission-id> --url http://127.0.0.1:8000
```

The same API is available from Python through `taskflow.remote.RemoteClient`.
See [docs/remote-submission.md](docs/remote-submission.md).

### Web console

```bash
pip install -e ".[web]"
taskflow web serve                    # API on http://127.0.0.1:8000
# or: python -m taskflow.webadmin

(cd web && npm install && npm run build)
TASKFLOW_WEBADMIN_WEB_DIST=web/dist taskflow web serve
```

The console (Vite + React + TypeScript) shows the dashboard, schedules, runs
and settings; the backend (`taskflow.webadmin`, FastAPI) serves both the JSON
API under `/api` and the built SPA. See
[docs/web-console.md](docs/web-console.md) and [web/README.md](web/README.md).

## Feature map

Honest status of the major areas, as of `main`:

| Area | Status | Notes |
|---|---|---|
| Core scheduler, workers, retries, limits | Shipped | 0.1.0 base, still the core |
| Memory / SQLite / Redis / PostgreSQL backends | Shipped | Compose freely; see the [backends table](#supported-backends) |
| Cron, interval, calendar, composite, event triggers | Shipped | Five-field cron is in-tree; six-field needs `[cron]` |
| Workflows (DAG, parallel, conditions, saga, suspend, retry, map) | Shipped | Steps can be appended at runtime, not edited or removed (WF-009 partial) |
| Application event log + replay | Shipped | Durable; at-least-once with optional consumer dedup |
| Admin API, RBAC, audit log, multi-tenancy | Shipped | Authentication is the embedding app's job |
| CLI | Shipped | `taskflow --help` is the source of truth |
| Web console + admin API | Shipped | `[web]` extra; no per-user auth UI |
| Remote submission (`RemoteClient`, `taskflow remote`) | Shipped | Shared API token only |
| Third-party plugin discovery | Shipped | `taskflow.plugins` entry points |
| RabbitMQ / SQS / Kafka / Pub/Sub / K8s Jobs | Planned | Not implemented; see [ADR 0006](docs/adr/0006-external-integrations-planned.md) |
| Distributed circuit-breaker state | Not implemented | Breakers are process-local by design ([ADR 0007](docs/adr/0007-circuit-breakers-process-local.md)) |
| Durable workflow execution (Temporal-style) | Planned | Workflow state persists; continuation needs a running scheduler |
| Exactly-once execution | Not a goal | Use at-least-once + idempotency |

## Supported backends

| Backend    | Queue | Persistence | Results | Coordination | Distributed | Durable |
|------------|:-----:|:-----------:|:-------:|:------------:|:-----------:|:-------:|
| Memory     | ✓     | ✓           | ✓       | ✓            | ✗           | ✗       |
| SQLite     | ✓     | ✓           | ✓       | ✓            | ✓ (1 host)  | ✓       |
| Redis      | ✓     | ✓ (limited queries) | ✓ | ✓        | ✓           | ✓       |
| PostgreSQL | ✓     | ✓           | ✓       | ✓            | ✓           | ✓       |

Per-backend configuration, capabilities and limitations:
[docs/backends/](docs/backends/memory.md).

## Architecture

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

   Web console:  React SPA  ──HTTP──►  taskflow.webadmin (FastAPI)
                                          └── Scheduler + SQLite (default)
```

Deeper dives: [architecture overview](docs/architecture/overview.md),
[lifecycles](docs/architecture/lifecycle.md),
[backend protocols](docs/architecture/backends.md),
[guarantees](docs/architecture/guarantees.md).

## CLI summary

`taskflow --help` prints the full surface; [docs/cli.md](docs/cli.md) has every
option, exit code and JSON mode.

| Group | Commands |
|---|---|
| Process | `worker start`, `scheduler start`, `web serve` |
| Inspect | `task list/inspect/history`, `queue list/inspect`, `schedule list/preview`, `workflow list/inspect/graph`, `dead-letter list/inspect` |
| Act | `task cancel/retry`, `schedule pause/resume/disable/enable/clone/recalc/delete`, `workflow cancel/retry`, `dead-letter retry/archive/discard/export`, `events replay` |
| Operate | `diagnose`, `doctor`, `audit list`, `events list`, `config show/validate`, `backend health/capabilities`, `plugins` |
| Remote | `remote submit/status/list/cancel` |
| Meta | `version`, `--version`, `--json` |

Exit codes: `0` success, `1` operational error, `2` usage error, `130`
interrupted.

## Testing

CI runs the suite on Python 3.12 through 3.15 (see
[.github/workflows/ci.yml](.github/workflows/ci.yml)). Locally:

```bash
pip install -e ".[dev]"
pytest                       # unit + integration + contract + reliability
pytest -m perf -s            # benchmarks (recorded, not asserted)
ruff check src tests         # lint
mypy src/taskflow            # static types
pytest --cov=src/taskflow     # coverage
```

Redis contract tests run against `fakeredis` by default; PostgreSQL contract
tests need a live server and skip without one. The web console has its own
Vitest suite (`cd web && npm test`). See
[docs/development/testing.md](docs/development/testing.md).

## Documentation

- [Getting started](docs/getting_started.md)
- [Documentation hub](docs/index.md)
- [Guides](docs/guides/tasks.md) — tasks, scheduling, workers, middleware,
  reliability, workflows, application events
- [Backend reference](docs/backends/memory.md)
- [Web console](docs/web-console.md) and [remote submission](docs/remote-submission.md)
- [Deployment](docs/deployment/local.md) — local, Docker, systemd, Kubernetes, cloud
- [API overview](docs/api/index.md) and [ergonomics](docs/api/ergonomics.md)
- [Errors](docs/errors.md), [FAQ](docs/FAQ.md), [glossary](docs/GLOSSARY.md)
- [Roadmap](docs/ROADMAP.md), [releases](docs/RELEASES.md), [benchmarks](docs/benchmarks.md)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md),
[SECURITY.md](SECURITY.md) and [SUPPORT.md](SUPPORT.md).

## License

MIT — see [LICENSE](LICENSE).
