# taskflow documentation

Everything in this directory, grouped by purpose. Start with
[getting_started.md](getting_started.md) if you are new, and read
[architecture/guarantees.md](architecture/guarantees.md) before depending on
delivery semantics in production.

## Getting started
- [Installation](installation.md) — the installer (works with no Python), its flags, prefixes, uninstall and troubleshooting.
- [Getting started](getting_started.md) — install, first in-process task, scheduling basics, and running a separate worker against SQLite, Redis or PostgreSQL.

## Guides
- [Tasks, context and results](guides/tasks.md) — defining and registering tasks, enqueueing, handles, `TaskContext`, sync/process execution, secrets.
- [Scheduling](guides/scheduling.md) — one-shot, interval, cron and calendar schedules, misfire policies, jitter, composite/event triggers, overlap policies, revisions and preview.
- [Workers](guides/workers.md) — running workers, lifecycle and draining, concurrency/lease/heartbeat options, middleware and the lifecycle event bus.
- [Reliability](guides/reliability.md) — retries, timeouts, dead letters, idempotency, crash recovery, rate limits and concurrency limits.
- [Advanced reliability](guides/advanced-reliability.md) — circuit breakers, poison messages, dead-letter management, audit log, RBAC and diagnostics.
- [Workflows](guides/workflows.md) — sequential and parallel steps, explicit DAG dependencies, failure handling, inspection and cancellation.
- [Application events](guides/events.md) — durable events, handler routing, deduplication, replay, event-triggered schedules and workflow suspension.
- [Notifications](notifications.md) — Discord, email and Telegram delivery for lifecycle events: settings, routing, templates, retries and security notes.
- [Extensions and plugins](guides/plugins.md) — packaging an extension with a `taskflow.plugins` entry point, the payload contract, explicit discovery/loading and the `taskflow plugins` CLI.

## Architecture
- [Overview](architecture/overview.md) — subsystem boundaries, the happy-path data flow and the scheduling loop.
- [Lifecycles and state machines](architecture/lifecycle.md) — invocation, schedule, worker and execution-attempt transitions.
- [Backend protocols](architecture/backends.md) — protocol families, capability discovery, composition and conformance suites.
- [Guarantees](architecture/guarantees.md) — precisely what delivery, fencing, leases, retries, timeouts and cancellation do and do not promise.

## Backends
- [Memory](backends/memory.md) — zero-configuration in-process backend for development, tests and small single-process apps.
- [SQLite](backends/sqlite.md) — durable single-host backend from the standard library.
- [Redis](backends/redis.md) — distributed queue and persistence with Lua atomicity.
- [PostgreSQL](backends/postgres.md) — the richest durable backend with `SKIP LOCKED` claims and indexed admin queries.

## Web console and remote submission
- [Web console backend](web-console.md) — the `taskflow.webadmin` FastAPI service, its `/api` endpoints, the React console and deployment.
- [Remote submission](remote-submission.md) — submitting tasks over HTTP with the `taskflow remote` CLI or `taskflow.remote.RemoteClient`.

## Deployment
- [Local development](deployment/local.md) — in-memory and SQLite loops, environment overrides and reload tips.
- [Docker and Compose](deployment/docker.md) — worker/scheduler/Redis/Postgres topology and graceful shutdown.
- [systemd](deployment/systemd.md) — Linux production units, scaling, monitoring and upgrades.
- [Kubernetes](deployment/kubernetes.md) — scheduler/worker topology, probes, scaling and graceful termination.
- [Cloud environments](deployment/cloud.md) — AWS, Google Cloud, Azure, Cloudflare and container platforms, with a universal checklist.

## Development
- [Testing and releasing](development/testing.md) — suite layout, commands, live-service gates, release steps and compatibility rules.
- [Custom backends](development/custom_backend.md) — implementing a protocol and shipping a third-party backend with the conformance suites.

## API
- [API overview](api/index.md) — core objects, decorators, selected `Scheduler` methods and the protocol extension surface.
- [Ergonomics layer](api/ergonomics.md) — `managed`, `run_task`, `gather`, `as_completed`, `wait_all`, awaitable handles and the `TaskContext` helpers.

## Reference
- [CLI reference](cli.md) — every `taskflow` command, option, exit code and JSON output mode.
- [Errors](errors.md) — exception hierarchy, structured hints and context, and aggregated configuration validation.
- [FAQ](FAQ.md) — common questions answered from the codebase, not marketing.
- [Glossary](GLOSSARY.md) — task, lease, fencing, outbox, saga, tenant and the rest of the vocabulary.
- [Upgrading](upgrading.md) — from 0.3.0 to 0.4.0: steps, behaviour changes, custom backends and what is not repaired.
- [Releases](RELEASES.md) — release and tag history, with highlights drawn from the changelog.
- [Roadmap and status](ROADMAP.md) — what each release delivered and what remains open, without dates or promises.
- [Benchmarks](benchmarks.md) — recorded microbenchmark numbers and how to read them.

## Architecture decision records (ADRs)
- [0001](adr/0001-backend-agnostic-protocols.md) — backend-agnostic protocol architecture.
- [0002](adr/0002-decorators-are-factories.md) — decorators are factories; parentheses are mandatory.
- [0003](adr/0003-at-least-once-delivery-with-fencing.md) — at-least-once delivery with fencing; no exactly-once claims.
- [0004](adr/0004-zero-dependency-core-and-cron.md) — zero-dependency core and the in-tree cron parser.
- [0005](adr/0005-cli-on-argparse.md) — CLI on argparse.
- [0006](adr/0006-external-integrations-planned.md) — external integrations (RabbitMQ, SQS, Kafka, Kubernetes) are planned, not implemented.
- [0007](adr/0007-circuit-breakers-process-local.md) — circuit breakers are process-local with a pluggable state core.
- [0008](adr/0008-application-events-durable-log.md) — application events are a durable log, not the lifecycle bus.
- [0009](adr/0009-overlap-policies-engine-enforced.md) — overlap policies are enforced by the scheduling engine.
- [0010](adr/0010-rbac-at-admin-boundary.md) — RBAC is enforced at the administration boundary.
- [0011](adr/0011-declared-schedule-identity.md) — a `@schedule()` declaration owns one stored schedule.

## Reports
- [Acceptance matrix](acceptance.md) — every PRD criterion with its status (PASS/PARTIAL/NOT IMPLEMENTED) and the tests that verify it.
- [Phase 0 report](phase0-report.md) — repository reconnaissance and gap analysis performed before the 0.2.0 enhancement work.
