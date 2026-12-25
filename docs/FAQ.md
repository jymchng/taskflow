# Frequently asked questions

Answers are grounded in this repository's documentation and code; where a
guarantee has limits, the limit is stated rather than smoothed over.

## What is taskflow?

A backend-agnostic, async-first Python task scheduling and execution
framework. You define tasks once and run them on in-process memory, SQLite,
Redis or PostgreSQL without changing application code. It includes a
scheduling engine, workers, retries and limits, workflows, application
events, and an administration API. It is not a wrapper around an existing
task queue.

## How is it different from Celery, RQ, APScheduler or Dramatiq?

taskflow is positioned in the README as combining the usability of
APScheduler, the distributed execution of Celery and Dramatiq, the simplicity
of RQ and selected workflow ideas from Temporal. Concretely, its own
documented design differs in three ways: infrastructure sits behind
interchangeable protocols (`QueueBackend`, `PersistenceBackend`,
`ResultStore`, `CoordinationBackend`); the core is async-first and has zero
runtime dependencies; and scheduling, queueing, reliability and workflows are
one integrated system rather than separate libraries. The project makes no
claims about the internals of those other frameworks.

## Which Python versions are supported?

Python 3.12 through 3.15. `pyproject.toml` declares
`requires-python = ">=3.12"`, classifiers list 3.12, 3.13, 3.14 and 3.15, and
CI runs the quality gate on the full matrix.

## Which backends are supported?

Memory, SQLite, Redis and PostgreSQL. Each provides queue, persistence,
results and coordination implementations, and they compose freely. Memory is
not durable or distributed; SQLite is durable but single-host; Redis and
PostgreSQL are distributed and durable. Redis persistence has limited admin
query support, and the Redis integration requires Redis 6+ with Lua scripting.

## Do I need Redis or PostgreSQL to get started?

No. The [default install](installation.md) is a zero-dependency core with in-memory and
SQLite support; `Scheduler()` defaults to memory backends. Redis, PostgreSQL,
croniter, PyYAML, pydantic, Prometheus, OpenTelemetry, and FastAPI/uvicorn (the
web console) are opt-in extras.

## What does "backend-agnostic" mean in practice?

Application code never imports a concrete backend for its business logic; you
inject queue, persistence, results and coordination objects into `Scheduler`.
The same task definitions run in-process during development and under
distributed workers in production. Backends declare capabilities so
unsupported behavior fails loudly instead of silently degrading, and shared
contract suites keep implementations honest.

## Is delivery exactly-once?

No. Delivery is **at-least-once**: a message is acknowledged only after the
invocation reached a terminal (or retrying) state via compare-and-set, the
result is durably persisted, and the execution record is fence-checked. A
crash in the window between those steps can redeliver a task. Exactly-once
execution is not provided and is not claimed. See
[architecture/guarantees.md](architecture/guarantees.md).

## If duplicates are possible, how do I make tasks safe?

Make task bodies idempotent, or pass `idempotency_key=` when enqueueing.
Backends with unique constraints or `SET NX` (memory, SQLite, Redis,
PostgreSQL) reject duplicate keys atomically within the retention window
(`TaskDefinition.idempotency_ttl`, 24 hours by default), returning the
original handle.

## What happens when a worker crashes mid-task?

Its queue claim carries a visibility lease. When the lease expires, the
attempt is marked lost, the invocation is requeued and another worker
redelivers it. Fencing tokens ensure the crashed worker cannot later commit
results or state if it wakes up.

## What is a fencing token and why do I care?

Every claim increments a monotonic fence counter. Finalization is accepted
only from the current fence; a stale owner gets a lost compare-and-set and
raises `LeaseLostError` without acknowledging or writing results. This
prevents a slow, resurrected worker from corrupting the authoritative state of
a task now owned by someone else.

## Do workflows support sagas?

Yes, as of 0.2.0. Steps can declare `compensation=`; compensations are
persisted and run strictly in reverse completion order, with per-step
`compensated` or `compensation_failed` outcomes recorded. Workflows also
support suspension on `wait_for_event`, retrying failed nodes without
re-running successes, map fan-out/fan-in, recorded definition versions and a
serializable DAG view.

## Are workflows durable across scheduler crashes?

Only partially. Workflow coordination state is persisted, but continuation
requires a running scheduler: a crash mid-advance is recovered by the next
completion event or the engine's periodic recovery. taskflow is an orchestration framework,
not a Temporal-style durable-execution engine; durable execution is documented
as planned.

## What is the difference between the event bus and application events?

`scheduler.on(EventType, handler)` is the in-process, best-effort lifecycle
bus (`TaskSucceeded`, `WorkerLost`, ...) and never touches durable state.
Application events (`scheduler.emit_event(...)`, `@event_handler(...)`) are a
durable, routed, replayable log on the persistence backends with retries,
dead-lettering, optional consumer deduplication and audited replay. Use the
latter when events must survive restarts.

## What is the Admin API, and does taskflow authenticate users?

`AdminAPI` is the authorized management façade: each operation declares a
permission, is checked before touching the scheduler, is audited, and redacts
declared sensitive arguments. taskflow does **not** authenticate users. Your
application establishes identity and constructs a `Principal`; the
`DefaultAuthorizer` role matrix (or a custom `Authorizer`) decides what that
principal may do. Anonymous principals are denied by default. Direct
`Scheduler` methods and the CLI are unguarded in-process surfaces by design.

## How does multi-tenancy work?

`tenant=` is carried on enqueues and records, and threaded through schedules,
dead letters, application events and audit entries. Tenant-scoped principals
may only act on their own tenant's records and cannot touch global,
tenant-unscoped records. This is logical isolation enforced at the admin
boundary inside one backend, not separate databases or credentials per tenant.

## Is the core really zero-dependency?

Yes. The base install uses only the standard library; every integration
(redis, psycopg, croniter, PyYAML, pydantic, prometheus-client,
opentelemetry-api) is an optional extra. Core modules never import optional
dependencies; guarded imports live in backend and observability modules.

## How do I run workers in production?

Run worker processes separate from the application:
`taskflow --config taskflow.toml worker start --app myapp.tasks --queues default,reports`.
Run one or more scheduler processes for schedules; claims are atomic, so
horizontal scaling needs no coordination. Workers drain on SIGTERM, so the
platform's stop timeout must exceed `drain_grace`. See
[deployment/](deployment/docker.md) and [guides/workers.md](guides/workers.md).

## Is there a web UI or an HTTP API?

Yes. `taskflow.webadmin` (the `[web]` extra) is a FastAPI service exposing an
admin API under `/api`, and the `web/` directory is a Vite/React console over
it. The same service accepts remote task submissions, which the
`taskflow remote` CLI and `taskflow.remote.RemoteClient` wrap. See
[web-console.md](web-console.md) and [remote-submission.md](remote-submission.md).
It is a single-user console with an optional shared API token, not a
multi-user authenticated product.

## How is it packaged?

As the `taskflow` distribution (wheel/sdist), MIT licensed, with `py.typed`,
extras (`cron`, `redis`, `postgres`, `sqlite`, `yaml`, `pydantic`, `metrics`,
`tracing`, `web`, `all`, `dev`) and a `taskflow` console entry point.
Python 3.12+ is required.

## What is the current release status?

The current release is **0.3.0** (ergonomics and performance), strictly
additive over **0.2.0** (advanced features) and **0.1.0** (the base
framework). [CHANGELOG.md](../CHANGELOG.md) is the source of truth for what
each release added and [acceptance.md](acceptance.md) for criterion-level
status: of the 67 numbered criteria, 65 are PASS and 2 are PARTIAL (WF-009,
runtime-added workflow steps, and OBS-005, queue age). A separate table lists documented non-goals and
not-implemented items (external brokers, distributed circuit-breaker state,
dynamic workflow steps). The project is pre-1.0 and marked Beta, so evaluate
the documented limitations against your production requirements. Test counts
are deliberately not quoted here; CI on `main` is the authority.

## Where do I go next?

The [documentation hub](index.md) links everything; the
[glossary](GLOSSARY.md) explains the vocabulary and the
[roadmap](ROADMAP.md) records delivered versus open work.
