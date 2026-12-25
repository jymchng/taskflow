# Backend reference: PostgreSQL

**Extras:** `pip install taskflow[postgres]` · **Requires:** PostgreSQL 14+.

## Purpose

Durable distributed deployments, transactional task management, persistent
scheduling (PRD 18.4). The richest admin/inspection experience (indexed
multi-filter queries, JSONB).

## Configuration

```python
from taskflow.backends.postgres import (
    PostgresQueue, PostgresPersistence, PostgresResultStore, PostgresCoordination,
)

dsn = "postgresql://taskflow@localhost/taskflow"
scheduler = Scheduler(
    queue=PostgresQueue(dsn, pool_size=10),
    persistence=PostgresPersistence(dsn, pool_size=10),
    results=PostgresResultStore(dsn, pool_size=5),
    coordination=PostgresCoordination(dsn),
)
```

Tables are created on first connect (`tf_*` prefix): `tf_messages`,
`tf_invocations`, `tf_executions`, `tf_schedules`, `tf_workers`,
`tf_results`, `tf_dead_letters`, `tf_idempotency`, `tf_outbox`,
`tf_workflows`, `tf_locks`, `tf_counters`, `tf_rate_events`,
`tf_token_buckets`, `tf_lease_sets`.

## Capabilities

| Feature | Support |
|---|---|
| atomic claims | yes — `FOR UPDATE SKIP LOCKED` |
| transactional outbox | yes — invocation + dispatch intent in one transaction |
| idempotency | yes — UNIQUE constraint + ON CONFLICT |
| JSONB trigger/options documents, indexed admin queries | yes |
| distributed (multi-host) | yes |
| advisory locks | available for leadership (lease-based locking is the default) |

## Status in this release

Implemented against psycopg 3 (`psycopg_pool.AsyncConnectionPool`) and
exercised by the full contract suite (`tests/contract/`), which is gated on a
live server:

```bash
TASKFLOW_TEST_POSTGRES_URL=postgresql://... pytest -m postgres
```

**The 0.2.0 delivery environment did not include a live PostgreSQL
server**, so the backend's contract suite was not executed there; the code is
complete and the SQL follows the same tested patterns as the SQLite backend.
The v2 contract suite runs on memory and SQLite by default. Run the gated
suite against your instance before production use (DELIVERY.md records this
limitation).

## Operational notes

- Use a dedicated schema/database; tables use the `tf_` prefix.
- `autovacuum` handles the high-churn message/invocation tables; monitor
  bloat on `tf_messages`.
- Starting an instance on an up-to-date database locks no table. An upgrade adds
  what is missing one statement at a time, each in its own transaction. Such a
  statement waits up to 30 seconds for transactions that use its table, and
  everybody else who needs the table waits behind it. After that the start fails
  with `BackendUnavailableError`; the next start goes on from there. Do not
  upgrade during a backup.
- Pool sizes: keep `pool_size` ≥ worker concurrency per process.
- Claims use `now()` (server clock) — worker host clock drift is tolerated.
- Checkpoint and event payloads are stored as JSON text (`TEXT`), so every value
  reads back as it was saved, including NaN and `"\u0000"`. Earlier versions used
  `JSONB`; the first connect of this version converts the columns. That rewrites
  `tf_events` under an exclusive lock, so plan for it if the event log is large.
  Instances of earlier versions keep working on the converted tables, but one
  that is already running can fail its first checkpoint or event read per pooled
  connection ("cached plan must not change result type"). Your own SQL needs a
  cast: `payload_json::jsonb ->> 'key'`.
