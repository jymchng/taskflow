# Architecture overview

taskflow separates responsibilities into subsystems with explicit protocols
(PRD 2.2). Nothing in application code depends on infrastructure; all
infrastructure implements framework protocols.

## Subsystem boundaries

| Subsystem | Responsibility | Protocol | Built-ins |
|---|---|---|---|
| Core models | states, definitions, invocations, context, handles | — (concrete) | — |
| Registry | deterministic task registration | — | `TaskRegistry` |
| Scheduling | when invocations become due | triggers + coordinator | cron / interval / calendar / once |
| Dispatching | where invocations are delivered | `Router`, `Dispatcher` | glob rules, custom strategy |
| Queue | message transport, claims, acks | `QueueBackend` | memory, sqlite, redis, postgres |
| Persistence | durable records (invocations, executions, schedules, workers, dead letters, workflows, outbox, idempotency) | `PersistenceBackend` | memory, sqlite, redis, postgres |
| Results | task return/failure payloads | `ResultStore` | memory, sqlite, redis, postgres |
| Coordination | locks+fences, counters, lease sets | `CoordinationBackend` | memory, sqlite, redis, postgres |
| Execution | invoking callables | `Executor` | asyncio, threads, processes |
| Limits | concurrency slots + rate limits | built on `CoordinationBackend` | local + distributed |
| Retry | failure→retry decisions | `RetryPolicy` (+ custom strategy) | fixed/linear/exponential/jitter |
| Middleware | lifecycle interception | `Middleware` | logging, timing, metrics, error reporting |
| Events | best-effort notifications | `EventBus` | typed event dataclasses |
| Workflows | dependency orchestration | `WorkflowRuntime` | sequential/parallel/DAG |
| Observability | logs, metrics, traces, health | collector/protocol | stdlib logging, in-memory metrics, optional prometheus/otel |
| Configuration | typed settings + precedence | — | TOML/JSON/YAML/env |
| Web console | HTTP admin API + SPA host | FastAPI app factory | `taskflow.webadmin`, React console in `web/` |

## Data flow (happy path)

```
enqueue(task, args)
  → registry.resolve → router.route → middleware.before_enqueue (critical)
  → serialize args (JSON, size-checked)
  → [outbox path] save invocation + dispatch intent in ONE transaction
  → engine drains outbox → queue.enqueue
  → worker.dequeue (claim + lease)
  → CAS invocation QUEUED→CLAIMED        (duplicate-delivery guard)
  → CAS CLAIMED→RUNNING, start ExecutionRecord (fence = claim fence)
  → limits.acquire (queue/global/rate/task)
  → middleware.before_execution (critical)
  → executor.execute (timeout enforced)
  → CAS → SUCCEEDED (or RETRYING/FAILED/TIMED_OUT/CANCELLED)
  → persist result → complete execution record (fence-checked)
  → acknowledge message
  → events.emit / middleware.after_execution (best-effort)
```

Every arrow marked *CAS* or *ONE transaction* fails closed: losing the race
means the loser never acks and never writes results (at-least-once delivery,
fenced writes). See [guarantees.md](guarantees.md).

## Scheduling loop

The engine ticks (default 1s): renew optional leadership → atomically claim
due schedules → resolve fires via the schedule's misfire policy → dispatch
invocations → advance `next_run_at` and release claims → drain the outbox →
periodically recover expired queue leases, requeue lost claims, mark lost
workers, run backend cleanup. Multiple engines may run concurrently; claim
atomicity prevents duplicate fires. See the
[coordinator source](../../src/taskflow/scheduler/coordinator.py) and the
[misfire policies](../guides/scheduling.md#misfire-handling).

## What is intentionally NOT here

- Durable workflow execution (Temporal-style) — workflow coordination state is
  persisted but continuation depends on a running scheduler; delivery remains
  at-least-once. Marked **planned**.
- Exactly-once execution. **Not promised**; combine at-least-once with
  idempotency keys.
- Forced termination of arbitrary sync code — threads/processes cannot be
  safely killed in Python; timeouts mark attempts and abandon the worker.
  See [guarantees.md](guarantees.md#timeouts-and-termination).
