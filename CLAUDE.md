# CLAUDE.md — instructions for AI coding agents

This file gives AI agents (Claude, and any assistant reading `AGENTS.md`)
actionable, project-specific rules. Read it before generating code, examples,
tests or documentation for this repository.

## What this project is

**taskflow** — a backend-agnostic, async-first Python task scheduling and
execution framework. Python 3.12+, zero-dependency core, optional extras for
redis/postgres/croniter/pydantic/prometheus/otel. Source layout: `src/`.
MIT licensed.

## Mandatory decorator convention

**Every decorator must be invoked with parentheses.** Bare usage (`@task`)
is prohibited everywhere and raises `TypeError` by construction (factories
take keyword-only arguments).

```python
@task(name="x", retries=3)   # right
@task()                      # right
@task                        # WRONG — never generate this
```

This applies to `@task()`, `@schedule()`, `@middleware()`, `@worker()`,
`@on_event()` and any future decorator. Do not implement dual-mode decorator
compatibility; do not use callable detection on the first argument.

## Architecture map (where things live)

```
src/taskflow/
  core/         states.py (state machines) · task.py (definitions, callable
                classification) · invocation.py · context.py · handle.py ·
                registry.py · messages.py
  serialization/  json_serializer.py (typed tags, allow-listed reconstruction),
                security.py (HMAC signing, size limits)
  queue/        protocols.py (QueueBackend), capabilities.py
  execution/    executor.py (protocol), base.py (bookkeeping),
                asyncio_executor.py, thread_executor.py, process_executor.py,
                timeout.py
  worker/       worker.py (claim → CAS → execute → persist → ack), heartbeat.py,
                shutdown.py
  scheduler/    scheduler.py (Scheduler facade — central public API), engine.py
                (tick loop), cron.py, interval.py, calendar.py, misfires.py,
                triggers.py, coordinator.py, schedules.py
  dispatcher/   dispatcher.py (transport + transactional outbox), routing.py
  persistence/  protocols.py (PersistenceBackend), models.py (records)
  results/      protocols.py (ResultStore)
  backends/     memory.py, sqlite.py, redis.py, postgres.py, base.py
                (CoordinationBackend protocol)
  retry/        policies.py, strategies.py
  limits/       concurrency.py (slots + rate limits over primitives)
  middleware/   protocols.py, manager.py, builtins.py
  events/       events.py (typed events), bus.py
  workflow/     workflow.py, runtime.py, graph.py
  observability/ logging.py, metrics.py, tracing.py, health.py
  config/       settings.py, validation.py
  cli/          main.py (argparse)
tests/          unit/ integration/ contract/ reliability/ performance/ fixtures/
docs/           architecture/ guides/ backends/ deployment/ development/ api/ adr/
examples/       basic/ scheduling/ distributed/ workflows/ custom_backend/
deploy/         systemd/ k8s/ Dockerfile docker-compose.yml
```

## Core invariants — do not break these

1. **Backend agnosticism.** Application code never references concrete
   backends; backends are injected into `Scheduler(...)`. Core modules must not
   import `redis`/`psycopg`/any optional dependency.
2. **Atomicity comes from the backend.** Claims, transitions and schedule
   claims are compare-and-set / transactional / Lua-atomic. Never implement
   check-then-write across separate calls and call it atomic.
3. **Acknowledgement timing.** A message is acked only after the invocation
   record reached a terminal (or RETRYING) state via CAS **and** the result is
   persisted. A lost CAS (`None` result) means lost ownership: raise
   `LeaseLostError`, do not ack, do not persist.
4. **Delivery is at-least-once.** Never claim exactly-once anywhere in docs or
   comments; point to `idempotency_key` for business-level dedup.
5. **Decorator convention.** Parentheses always (see above).
6. **Zero-dependency core.** Optional imports are guarded and live in
   backend/observability modules only.
7. **No hidden background threads.** Long-lived loops are asyncio tasks with
   documented lifecycles (`engine`, `worker`, `heartbeat`).
8. **Central state machine.** Any new transition must be added to
   `core/states.py` `_TRANSITIONS` first; workers/persistence validate against
   it.

## Conventions

- Python 3.12+, `from __future__ import annotations`, modern typing
  (`X | None`), `datetime.UTC`.
- Names: modules `snake_case.py`; classes `PascalCase`; constants
  `UPPER_SNAKE`; private helpers `_leading_underscore`.
- Exceptions derive from `TaskflowError` (see `exceptions.py` hierarchy).
- Docstrings on every public class/method; no docstrings that merely repeat
  the name; examples must run.
- Timezone-aware UTC datetimes everywhere (`taskflow._utils.utcnow`,
  `to_utc`); naive datetimes are interpreted as UTC.

## Commands

```bash
uv venv && uv pip install -e ".[dev]"   # environment
pytest                                  # whole suite (fast, <30s)
pytest tests/unit -q                    # unit only
pytest -m perf -s                       # benchmarks (record, never assert claims)
ruff check src tests                    # lint (must pass)
ruff format src tests                   # formatting
mypy src/taskflow                       # must pass, zero errors
```

Redis-backed tests run against `fakeredis` (with Lua) automatically; live
services are used when `TASKFLOW_TEST_REDIS_URL` / `TASKFLOW_TEST_POSTGRES_URL`
are set.

## Commit conventions

Conventional commits (`feat:`, `fix:`, `docs:`, `test:`, `refactor:`,
`chore:`); branches `feat/...`, `fix/...`, etc. See CONTRIBUTING.md.

## When touching reliability-sensitive code

Areas requiring explicit tests for every change: atomic claiming, lease
expiry, acknowledgement timing, retry behaviour, worker crashes, duplicate
delivery, stale worker ownership (fencing), cancellation, result persistence,
concurrent schedule evaluation. The reliability suite
(`tests/reliability/`) exists for this — extend it, do not weaken it.

## Documentation duties

- Public API changes → docstrings + `docs/api/index.md`.
- Behavioural guarantees → `docs/architecture/guarantees.md`.
- Significant architectural decisions → new ADR in `docs/adr/`.
- Never document unimplemented behaviour; mark planned work "Planned".
