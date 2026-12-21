# Backend reference: SQLite

**Extras:** none — provided by the Python standard library.

## Purpose

Single-machine persistent deployments, development, and lightweight production
workloads (PRD 18.2).

## Configuration

```python
from taskflow.backends.sqlite import (
    SQLiteQueue, SQLitePersistence, SQLiteResultStore, SQLiteCoordination,
)

path = "app.sqlite3"
scheduler = Scheduler(
    queue=SQLiteQueue(path),
    persistence=SQLitePersistence(path),
    results=SQLiteResultStore(path),
    coordination=SQLiteCoordination(path),
)
```

CLI/`taskflow.toml`:

```toml
[taskflow]
backend = "sqlite"
sqlite_path = "app.sqlite3"
```

## Capabilities

| Feature | Support |
|---|---|
| durable records, restart recovery | yes (WAL mode, `busy_timeout`) |
| atomic claims | yes (`BEGIN IMMEDIATE` transactions, DB-clock predicates) |
| transactional outbox, idempotency, dead letters, workflows | yes |
| distributed (multi-process, one host) | yes — multiple processes may share the file |
| multi-host | **no** — use Redis/PostgreSQL |
| capacity limits | not implemented (queues grow unbounded; use retention/cleanup) |

## Operational notes

- WAL journal mode + `busy_timeout=30000` + a single serialized writer per
  process. Multiple *processes* on one host share the file safely; throughput
  is bounded by SQLite write locking (thousands of enqueues/sec, modest
  claim/ack rates).
- Claim queries compare against the database clock, tolerating host clock
  drift between worker processes.
- Schema versioning uses `PRAGMA user_version`; migrations run on connect.
- Put the file on local SSD, not NFS. Back it up like any SQLite database.
