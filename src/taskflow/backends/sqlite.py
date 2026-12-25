"""SQLite backend: durable queues, persistence, results and coordination.

Scope (PRD 18.2): single-machine persistent deployments, development, and
lightweight production workloads. SQLite's write concurrency and locking
behaviour are respected:

* WAL mode + ``busy_timeout`` + a single serialized writer connection;
* every multi-row mutation runs in one ``BEGIN IMMEDIATE`` transaction —
  atomicity comes from the database, never from application-level assumptions
  (PRD 10.3);
* claim operations use compare-and-set updates inside transactions, so
  multiple processes can share one database file safely;
* timestamps use the database clock (``julianday('now')``) in claim queries to
  tolerate host clock drift between worker processes.

Use ``:memory:`` for ephemeral in-process durability tests.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from collections.abc import AsyncIterator, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

from taskflow._utils import from_epoch, new_id, new_token, to_utc, utcnow
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import ClaimedMessage, LeaseInfo, QueueStats, TaskMessage
from taskflow.core.states import ExecutionStatus, ScheduleStatus, TaskState
from taskflow.exceptions import MessageNotFoundError
from taskflow.persistence.models import (
    AuditRecord,
    CheckpointRecord,
    DeadLetterRecord,
    EventRecord,
    ExecutionClaim,
    ExecutionRecord,
    OutboxRecord,
    ScheduleRecord,
    WorkerRecord,
)
from taskflow.persistence.protocols import (
    FINISHED_STATES,
    FINISHED_WORKFLOWS,
    InvocationFilter,
    Page,
    PersistenceCapabilities,
)
from taskflow.persistence.workflow_documents import (
    dump_workflow_document,
    load_workflow_document,
)
from taskflow.queue.capabilities import QueueCapabilities
from taskflow.results.protocols import ResultRecord
from taskflow.serialization.json_serializer import JSONSerializer

__all__ = [
    "SQLiteCoordination",
    "SQLitePersistence",
    "SQLiteQueue",
    "SQLiteResultStore",
]

_SCHEMA_VERSION = 4

# Migration DDL: additive, idempotent, applied to databases created with
# schema version 1. New deployments get the same shape from _DDL.
_MIGRATION_V2 = """
ALTER TABLE schedules ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE schedules ADD COLUMN overlap_policy TEXT NOT NULL DEFAULT 'allow';
ALTER TABLE schedules ADD COLUMN tenant TEXT;
ALTER TABLE invocations ADD COLUMN schedule_id TEXT;
ALTER TABLE invocations ADD COLUMN scheduled_fire_time REAL;
ALTER TABLE outbox ADD COLUMN claimed_by TEXT;
ALTER TABLE outbox ADD COLUMN lease_expires REAL;
ALTER TABLE outbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN last_error TEXT;
ALTER TABLE dead_letters ADD COLUMN classification TEXT NOT NULL DEFAULT 'exhausted';
ALTER TABLE dead_letters ADD COLUMN args_json TEXT;
ALTER TABLE dead_letters ADD COLUMN kwargs_json TEXT;
ALTER TABLE dead_letters ADD COLUMN archived INTEGER NOT NULL DEFAULT 0;
ALTER TABLE dead_letters ADD COLUMN archived_at REAL;
ALTER TABLE dead_letters ADD COLUMN tenant TEXT;
"""

# Finished invocations of one range of ids that nothing needs any more, except that
# schedules are checked separately. MAX: a cancel does not set finished_at, and a
# retried invocation keeps the old one until it finishes again.
_SELECT_DELETABLE = f"""SELECT i.id FROM invocations i
    WHERE i.id > ? AND i.id <= ?
      AND i.status IN ({", ".join(f"'{state.value}'" for state in FINISHED_STATES)})
      AND MAX(COALESCE(i.finished_at, 0), COALESCE(i.updated_at, 0), COALESCE(i.created_at, 0))
          BETWEEN 1 AND ?
      AND NOT EXISTS (SELECT 1 FROM idempotency k
                      WHERE k.key = i.idempotency_key AND k.invocation_id = i.id AND k.expires_at > ?)
      AND NOT EXISTS (SELECT 1 FROM workflows w
                      WHERE w.id = i.workflow_id AND w.status NOT IN {FINISHED_WORKFLOWS})
      AND i.id NOT IN (SELECT invocation_id FROM dead_letters WHERE NOT resolved)"""

# Version 3: each rate event carries the end of its own window, so cleanup does
# not have to guess how long the event still counts.
_MIGRATION_V3 = "ALTER TABLE rate_events ADD COLUMN expires REAL"

# Rows without an expiry were written before version 3; keep the former rule.
_PURGE_RATE_EVENTS = """DELETE FROM rate_events
    WHERE expires <= :now OR (expires IS NULL AND ts <= :now - 3600)"""

_EXTRA_TABLES_V2 = """
CREATE TABLE IF NOT EXISTS audit_log (
    id TEXT PRIMARY KEY,
    at REAL,
    actor TEXT NOT NULL DEFAULT 'system',
    action TEXT NOT NULL,
    target_type TEXT NOT NULL DEFAULT '',
    target_id TEXT NOT NULL DEFAULT '',
    details_json TEXT NOT NULL DEFAULT '{}',
    tenant TEXT
);
CREATE INDEX IF NOT EXISTS idx_audit_target ON audit_log (target_type, target_id);
CREATE INDEX IF NOT EXISTS idx_audit_action ON audit_log (action);

CREATE TABLE IF NOT EXISTS checkpoints (
    invocation_id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    payload_json TEXT NOT NULL DEFAULT '{}',
    updated_at REAL
);

CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    attributes_json TEXT NOT NULL DEFAULT '{}',
    occurred_at REAL,
    source TEXT NOT NULL DEFAULT 'application',
    tenant TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    correlation_id TEXT,
    dead_letter INTEGER NOT NULL DEFAULT 0,
    delivery_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_type ON events (event_type, occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_dead ON events (dead_letter);

CREATE TABLE IF NOT EXISTS event_consumers (
    event_id TEXT NOT NULL,
    consumer TEXT NOT NULL,
    PRIMARY KEY (event_id, consumer)
);
"""

_DDL = """
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    task_name TEXT NOT NULL,
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 0,
    payload BLOB NOT NULL,
    format TEXT NOT NULL DEFAULT 'json',
    headers_json TEXT NOT NULL DEFAULT '{}',
    ready_at REAL,
    created_at REAL NOT NULL,
    delivery_count INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'ready',
    lease_token TEXT,
    lease_expires REAL,
    fence INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_messages_claim ON messages (queue, state, priority DESC, id);
CREATE INDEX IF NOT EXISTS idx_messages_delayed ON messages (state, ready_at);

CREATE TABLE IF NOT EXISTS invocations (
    id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    args_json TEXT NOT NULL DEFAULT '[]',
    kwargs_json TEXT NOT NULL DEFAULT '{}',
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    created_at REAL,
    scheduled_at REAL,
    started_at REAL,
    finished_at REAL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 1,
    timeout REAL,
    worker_id TEXT,
    correlation_id TEXT,
    idempotency_key TEXT,
    tenant TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    headers_json TEXT NOT NULL DEFAULT '{}',
    workflow_id TEXT,
    parent_task_id TEXT,
    next_retry_at REAL,
    last_error TEXT,
    result_id TEXT,
    updated_at REAL
);
CREATE INDEX IF NOT EXISTS idx_inv_status ON invocations (status, queue);
CREATE INDEX IF NOT EXISTS idx_inv_task ON invocations (task_name);
CREATE INDEX IF NOT EXISTS idx_inv_corr ON invocations (correlation_id);
CREATE INDEX IF NOT EXISTS idx_inv_wf ON invocations (workflow_id);

CREATE TABLE IF NOT EXISTS executions (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    status TEXT NOT NULL,
    worker_id TEXT,
    started_at REAL,
    finished_at REAL,
    duration REAL,
    result_ref TEXT,
    error TEXT,
    exc_type TEXT,
    traceback TEXT,
    fence INTEGER NOT NULL DEFAULT 0,
    lease_expires REAL
);
CREATE INDEX IF NOT EXISTS idx_exec_inv ON executions (invocation_id);
CREATE INDEX IF NOT EXISTS idx_exec_running ON executions (status, lease_expires);

CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    args_json TEXT NOT NULL DEFAULT '[]',
    kwargs_json TEXT NOT NULL DEFAULT '{}',
    trigger_json TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    status TEXT NOT NULL DEFAULT 'active',
    misfire_policy TEXT NOT NULL DEFAULT 'fire_once',
    queue TEXT NOT NULL DEFAULT 'default',
    priority INTEGER NOT NULL DEFAULT 0,
    max_runs INTEGER,
    start_at REAL,
    end_at REAL,
    next_run_at REAL,
    last_run_at REAL,
    run_count INTEGER NOT NULL DEFAULT 0,
    locked_by TEXT,
    lease_expires REAL,
    created_at REAL,
    updated_at REAL,
    correlation_id TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    description TEXT,
    options_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_sched_due ON schedules (status, next_run_at);

CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    pid INTEGER NOT NULL,
    status TEXT NOT NULL,
    concurrency INTEGER NOT NULL DEFAULT 1,
    queues_json TEXT NOT NULL DEFAULT '[]',
    version TEXT NOT NULL DEFAULT '',
    started_at REAL,
    last_heartbeat REAL,
    capabilities_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS results (
    invocation_id TEXT PRIMARY KEY,
    payload BLOB NOT NULL,
    format TEXT NOT NULL DEFAULT 'json',
    result_type TEXT NOT NULL,
    created_at REAL,
    expires_at REAL
);
CREATE INDEX IF NOT EXISTS idx_results_expiry ON results (expires_at);

CREATE TABLE IF NOT EXISTS dead_letters (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    task_name TEXT NOT NULL,
    queue TEXT NOT NULL,
    error TEXT NOT NULL,
    exc_type TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    created_at REAL,
    resolved INTEGER NOT NULL DEFAULT 0,
    resolved_at REAL
);

CREATE TABLE IF NOT EXISTS idempotency (
    key TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    expires_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    message_json TEXT NOT NULL,
    created_at REAL,
    sent_at REAL
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox (sent_at);

CREATE TABLE IF NOT EXISTS workflows (
    id TEXT PRIMARY KEY,
    document_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at REAL,
    updated_at REAL
);
CREATE INDEX IF NOT EXISTS idx_workflows_status ON workflows (status, id);

CREATE TABLE IF NOT EXISTS locks (
    key TEXT PRIMARY KEY,
    owner TEXT,
    fence INTEGER NOT NULL DEFAULT 0,
    expires REAL
);

CREATE TABLE IF NOT EXISTS counters (
    name TEXT NOT NULL,
    bucket TEXT NOT NULL,
    value INTEGER NOT NULL DEFAULT 0,
    expires REAL NOT NULL,
    PRIMARY KEY (name, bucket)
);

CREATE TABLE IF NOT EXISTS rate_events (
    name TEXT NOT NULL,
    ts REAL NOT NULL,
    expires REAL
);
CREATE INDEX IF NOT EXISTS idx_rate_events ON rate_events (name, ts);

CREATE TABLE IF NOT EXISTS token_buckets (
    key TEXT PRIMARY KEY,
    tokens REAL NOT NULL,
    last_ts REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS lease_sets (
    key TEXT NOT NULL,
    member TEXT NOT NULL,
    expires REAL NOT NULL,
    PRIMARY KEY (key, member)
);
"""


def _ensure_schema(conn: sqlite3.Connection) -> None:
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    if version >= _SCHEMA_VERSION:
        return
    conn.executescript(_DDL)
    conn.executescript(_EXTRA_TABLES_V2)
    if version < 2:
        # Additive column migration (idempotent: skip columns that exist).
        existing = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(schedules)").fetchall()
        }
        for statement in _MIGRATION_V2.strip().splitlines():
            statement = statement.strip()
            if not statement:
                continue
            table = statement.split()[2]
            column = statement.split()[4]
            if table == "schedules" and column in existing:
                continue
            try:
                conn.execute(statement)
            except sqlite3.OperationalError:
                # Column already present (concurrent opener); safe to skip.
                pass
    if version < 3:
        try:
            conn.execute(_MIGRATION_V3)
        except sqlite3.OperationalError as exc:
            # Present already in new databases, or added by a concurrent opener.
            if "duplicate column" not in str(exc):
                raise
    conn.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")


class _DB:
    """Serialized async wrapper around one SQLite connection."""

    def __init__(self, path: str | Path, *, pragmas: bool = True) -> None:
        path_str = str(path)
        if path_str != ":memory:":
            parent = Path(path_str).parent
            if str(parent) not in ("", "."):
                parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(path_str, check_same_thread=False, isolation_level=None, timeout=30.0)
        # Not the event loop's shared pool: synchronous tasks run there, and
        # enough of them would block every call, lease renewals included. One
        # thread is enough because the lock admits one call at a time.
        self._threads: ThreadPoolExecutor | None = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="taskflow-sqlite"
        )
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        with self._lock:
            if pragmas and path_str != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=30000")
            _ensure_schema(self._conn)

    # -- sync primitives (called in the thread of run()) ---------------------------
    def query(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def execute(self, sql: str, params: Sequence[Any] | dict[str, Any] = ()) -> int:
        with self._lock:
            cursor = self._conn.execute(sql, params)
            return cursor.rowcount

    def transaction(self, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                result = fn(self._conn)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    async def run(self, fn: Callable[[], Any]) -> Any:
        if self._threads is None:
            return await asyncio.to_thread(fn)  # closed: let sqlite3 report it
        return await asyncio.get_running_loop().run_in_executor(self._threads, fn)

    def close(self) -> None:
        with self._lock:
            self._conn.close()
        if self._threads is not None:
            self._threads.shutdown(wait=False)
            self._threads = None


def _db_now(conn: sqlite3.Connection | None = None) -> float:
    """Database clock: tolerant of host drift when run inside a txn."""
    if conn is not None:
        row = conn.execute("SELECT (julianday('now') - 2440587.5) * 86400.0 AS ts").fetchone()
        return float(row["ts"])
    return utcnow().timestamp()


# ====================================================================== #
# Queue
# ====================================================================== #
class SQLiteQueue:
    """Durable queue on SQLite: priorities, delays, leases, ack/nack."""

    def __init__(self, path: str | Path = "taskflow.sqlite3", *, default_lease_seconds: float = 300.0) -> None:
        self._db = _DB(path)
        self._lease = default_lease_seconds
        self._paused: set[str] = set()

    async def connect(self) -> None:
        await asyncio.sleep(0)

    async def close(self) -> None:
        self._db.close()

    async def now(self) -> datetime:
        def _read() -> datetime:
            with self._db._lock:
                return from_epoch(_db_now(self._db._conn))

        return await self._db.run(_read)

    def capabilities(self) -> QueueCapabilities:
        return QueueCapabilities(
            delayed_delivery=True,
            priority=True,
            fifo=True,
            visibility_timeout=True,
            acknowledgement=True,
            nack_requeue=True,
            transactions=True,
            distributed=True,
            durable=True,
            at_least_once=True,
            at_most_once=False,
            queue_pause=True,
            purge=True,
            capacity_limits=False,
            fenced_claims=True,
        )

    async def health(self) -> dict[str, Any]:
        def _check() -> dict[str, Any]:
            self._db.query("SELECT 1")
            return {"healthy": True, "backend": "sqlite"}

        return await self._db.run(_check)

    # -- produce ----------------------------------------------------------
    async def enqueue(self, message: TaskMessage) -> None:
        created = message.created_at or utcnow()
        ready = to_utc(message.ready_at) if message.ready_at else None
        state = "delayed" if ready is not None and ready > utcnow() else "ready"
        payload = {
            "id": message.id,
            "invocation_id": message.invocation_id,
            "task_name": message.task_name,
            "queue": message.queue,
            "priority": message.priority,
            "attempt": message.attempt,
            "payload": sqlite3.Binary(message.payload),
            "format": message.format,
            "headers_json": json.dumps(message.headers or {}),
            "ready_at": ready.timestamp() if ready else None,
            "created_at": created.timestamp(),
            "state": state,
            "delivery_count": message.delivery_count,
        }

        def _write() -> None:
            self._db.execute(
                """INSERT OR REPLACE INTO messages
                   (id, invocation_id, task_name, queue, priority, attempt, payload, format,
                    headers_json, ready_at, created_at, delivery_count, state)
                   VALUES (:id, :invocation_id, :task_name, :queue, :priority, :attempt, :payload,
                           :format, :headers_json, :ready_at, :created_at, :delivery_count, :state)""",
                payload,
            )

        await self._db.run(_write)

    # -- consume ----------------------------------------------------------
    async def dequeue(
        self,
        *,
        queues: list[str] | tuple[str, ...],
        timeout: float | None = None,
        lease_seconds: float = 300.0,
    ) -> ClaimedMessage | None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout if timeout is not None else None
        while True:
            claimed = await self._try_claim(queues, lease_seconds)
            if claimed is not None:
                return claimed
            remaining = 0.05
            if deadline is not None:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return None
            await asyncio.sleep(min(0.05, max(remaining, 0.0)) or 0.05)

    async def _try_claim(
        self, queues: list[str] | tuple[str, ...], lease_seconds: float
    ) -> ClaimedMessage | None:
        candidates = [q for q in queues if q not in self._paused]
        if not candidates:
            return None
        placeholders = ",".join("?" for _ in candidates)

        def _claim() -> dict[str, Any] | None:
            def txn(conn: sqlite3.Connection) -> dict[str, Any] | None:
                now = _db_now(conn)
                conn.execute(
                    """UPDATE messages SET state='ready', lease_token=NULL, lease_expires=NULL,
                       delivery_count = delivery_count + 1
                       WHERE state='in_flight' AND lease_expires IS NOT NULL AND lease_expires <= ?""",
                    (now,),
                )
                conn.execute(
                    """UPDATE messages SET state='ready'
                       WHERE state='delayed' AND ready_at IS NOT NULL AND ready_at <= ?""",
                    (now,),
                )
                row = conn.execute(
                    f"""SELECT * FROM messages
                        WHERE state='ready' AND queue IN ({placeholders})
                        ORDER BY priority DESC, id LIMIT 1""",
                    tuple(candidates),
                ).fetchone()
                if row is None:
                    return None
                fence = int(row["fence"]) + 1
                token = new_token()
                expires = now + lease_seconds
                conn.execute(
                    """UPDATE messages SET state='in_flight', lease_token=?, lease_expires=?, fence=?,
                       delivery_count = delivery_count + 1 WHERE id=?""",
                    (token, expires, fence, row["id"]),
                )
                return {
                    "row": dict(row),
                    "fence": fence,
                    "token": token,
                    "expires": expires,
                }

            return self._db.transaction(txn)

        result = await self._db.run(_claim)
        if result is None:
            return None
        row = result["row"]
        message = _row_to_message(row)
        message.delivery_count = int(row["delivery_count"]) + 1
        lease = LeaseInfo(
            token=result["token"],
            expires_at=from_epoch(result["expires"]),
            fence=result["fence"],
        )
        return ClaimedMessage(message=message, lease=lease)

    async def renew_lease(self, claimed: ClaimedMessage, *, lease_seconds: float) -> datetime:
        def _write() -> datetime:
            def txn(conn: sqlite3.Connection) -> datetime:
                now = _db_now(conn)
                expires = now + lease_seconds
                cursor = conn.execute(
                    "UPDATE messages SET lease_expires=? WHERE id=? AND lease_token=? AND state='in_flight'",
                    (expires, claimed.message.id, claimed.lease.token),
                )
                if cursor.rowcount == 0:
                    raise MessageNotFoundError(f"message {claimed.message.id} lease lost")
                return from_epoch(expires)

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def acknowledge(
        self, message_id: str, *, queue: str, claim: ClaimedMessage | None = None
    ) -> None:
        def _write() -> None:
            def txn(conn: sqlite3.Connection) -> None:
                sql = "DELETE FROM messages WHERE id=? AND queue=? AND state='in_flight'"
                params: tuple[Any, ...] = (message_id, queue)
                if claim is not None:
                    sql += " AND lease_token=?"
                    params = (*params, claim.lease.token)
                if conn.execute(sql, params).rowcount == 0:
                    raise MessageNotFoundError(f"message {message_id} is not in flight for this claim")

            self._db.transaction(txn)

        await self._db.run(_write)

    async def reject(
        self,
        message_id: str,
        *,
        queue: str,
        requeue: bool = False,
        delay: float | None = None,
        claim: ClaimedMessage | None = None,
    ) -> None:
        def _write() -> None:
            def txn(conn: sqlite3.Connection) -> None:
                now = _db_now(conn)
                row = conn.execute(
                    "SELECT * FROM messages WHERE id=? AND queue=? AND state='in_flight'",
                    (message_id, queue),
                ).fetchone()
                if row is None or (claim is not None and row["lease_token"] != claim.lease.token):
                    raise MessageNotFoundError(f"message {message_id} is not in flight for this claim")
                if not requeue:
                    conn.execute("DELETE FROM messages WHERE id=?", (message_id,))
                    return
                if delay:
                    conn.execute(
                        "UPDATE messages SET state='delayed', ready_at=?, lease_token=NULL, lease_expires=NULL WHERE id=?",
                        (now + delay, message_id),
                    )
                else:
                    conn.execute(
                        "UPDATE messages SET state='ready', lease_token=NULL, lease_expires=NULL WHERE id=?",
                        (message_id,),
                    )

            self._db.transaction(txn)

        await self._db.run(_write)

    async def recover_expired(self) -> int:
        def _write() -> int:
            def txn(conn: sqlite3.Connection) -> int:
                now = _db_now(conn)
                cursor = conn.execute(
                    """UPDATE messages SET state='ready', lease_token=NULL, lease_expires=NULL,
                       delivery_count = delivery_count + 1
                       WHERE state='in_flight' AND lease_expires IS NOT NULL AND lease_expires <= ?""",
                    (now,),
                )
                return cursor.rowcount

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def purge(self, queue: str) -> int:
        def _write() -> int:
            return self._db.execute("DELETE FROM messages WHERE queue=?", (queue,))

        return await self._db.run(_write)

    async def pause(self, queue: str) -> None:
        self._paused.add(queue)

    async def resume(self, queue: str) -> None:
        self._paused.discard(queue)

    async def stats(self, queue: str) -> QueueStats:
        def _read() -> QueueStats:
            rows = self._db.query(
                "SELECT state, COUNT(*) AS n FROM messages WHERE queue=? GROUP BY state",
                (queue,),
            )
            counts = {row["state"]: int(row["n"]) for row in rows}
            return QueueStats(
                name=queue,
                ready=counts.get("ready", 0),
                delayed=counts.get("delayed", 0),
                in_flight=counts.get("in_flight", 0),
                paused=queue in self._paused,
            )

        return await self._db.run(_read)

    async def depths(self, queues: list[str] | tuple[str, ...]) -> dict[str, int]:
        def _read() -> dict[str, int]:
            out: dict[str, int] = {}
            for queue in queues:
                row = self._db.query(
                    "SELECT COUNT(*) AS n FROM messages WHERE queue=?", (queue,)
                )
                out[queue] = int(row[0]["n"]) if row else 0
            return out

        return await self._db.run(_read)


def _row_to_message(row: dict[str, Any]) -> TaskMessage:
    ready_at = row.get("ready_at")
    created_at = row.get("created_at")
    return TaskMessage(
        id=row["id"],
        invocation_id=row["invocation_id"],
        task_name=row["task_name"],
        queue=row["queue"],
        priority=int(row["priority"]),
        attempt=int(row["attempt"]),
        payload=bytes(row["payload"]),
        format=row["format"],
        headers=json.loads(row["headers_json"] or "{}"),
        ready_at=from_epoch(ready_at) if ready_at else None,
        created_at=from_epoch(created_at) if created_at else None,
        delivery_count=int(row.get("delivery_count") or 0),
    )


# ====================================================================== #
# Persistence
# ====================================================================== #
class SQLitePersistence:
    """Durable persistence: invocations, executions, schedules, workers,
    dead letters, workflows, idempotency, outbox (one transaction each)."""

    def __init__(self, path: str | Path = "taskflow.sqlite3") -> None:
        self._db = _DB(path)
        self._serializer = JSONSerializer(allow_all=True)

    async def connect(self) -> None:
        await asyncio.sleep(0)

    async def close(self) -> None:
        self._db.close()

    async def now(self) -> datetime:
        def _read() -> datetime:
            with self._db._lock:
                return from_epoch(_db_now(self._db._conn))

        return await self._db.run(_read)

    def capabilities(self) -> PersistenceCapabilities:
        return PersistenceCapabilities(
            transactions=True,
            atomic_claim=True,
            outbox=True,
            migrations=True,
            durable=True,
            distributed=True,
            json_queries=False,
            dead_letter=True,
            idempotency=True,
            fenced_transitions=True,
            transition_effects=True,
            retention=True,
        )

    async def health(self) -> dict[str, Any]:
        def _check() -> dict[str, Any]:
            self._db.query("SELECT 1")
            return {"healthy": True, "backend": "sqlite"}

        return await self._db.run(_check)

    # -- invocations --------------------------------------------------------
    async def save_invocation(
        self, invocation: TaskInvocation, *, dispatch: TaskMessage | None = None
    ) -> None:
        row = _invocation_to_row(invocation, self._serializer)

        def _write() -> None:
            def txn(conn: sqlite3.Connection) -> None:
                _insert_invocation(conn, row)
                if dispatch is not None:
                    _add_to_outbox(conn, dispatch)

            self._db.transaction(txn)

        await self._db.run(_write)

    async def get_invocation(self, invocation_id: str) -> TaskInvocation | None:
        def _read() -> TaskInvocation | None:
            row = self._db.query("SELECT * FROM invocations WHERE id=?", (invocation_id,))
            return _row_to_invocation(row[0], self._serializer) if row else None

        return await self._db.run(_read)

    async def transition_invocation(
        self,
        invocation_id: str,
        *,
        to_status: TaskState,
        expected_from: frozenset[TaskState],
        worker_id: str | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        attempts: int | None = None,
        next_retry_at: datetime | None = None,
        last_error: str | None = None,
        result_id: str | None = None,
        owner: ExecutionClaim | None = None,
        headers: dict[str, str] | None = None,
        scheduled_at: datetime | None = None,
        dispatch: TaskMessage | None = None,
        dead_letter: DeadLetterRecord | None = None,
    ) -> TaskInvocation | None:
        expected = sorted(state.value for state in expected_from)

        def _write() -> TaskInvocation | None:
            def txn(conn: sqlite3.Connection) -> TaskInvocation | None:
                row = conn.execute("SELECT * FROM invocations WHERE id=?", (invocation_id,)).fetchone()
                if row is None or row["status"] not in expected:
                    return None
                if owner is not None:
                    owned = conn.execute(
                        "SELECT 1 FROM executions WHERE id=? AND fence=? AND status='running'",
                        (owner.execution_id, owner.fence),
                    ).fetchone()
                    if owned is None:
                        return None
                sets = ["status=?", "updated_at=?"]
                params: list[Any] = [to_status.value, utcnow().timestamp()]
                if worker_id is not None:
                    sets.append("worker_id=?")
                    params.append(worker_id)
                if started_at is not None:
                    sets.append("started_at=?")
                    params.append(started_at.timestamp())
                if finished_at is not None:
                    sets.append("finished_at=?")
                    params.append(finished_at.timestamp())
                if attempts is not None:
                    sets.append("attempts=?")
                    params.append(attempts)
                if next_retry_at is not None:
                    sets.append("next_retry_at=?")
                    params.append(next_retry_at.timestamp())
                if last_error is not None:
                    sets.append("last_error=?")
                    params.append(last_error)
                if result_id is not None:
                    sets.append("result_id=?")
                    params.append(result_id)
                if headers is not None:
                    sets.append("headers_json=?")
                    params.append(json.dumps(headers))
                if scheduled_at is not None:
                    sets.append("scheduled_at=?")
                    params.append(scheduled_at.timestamp())
                params.append(invocation_id)
                conn.execute(f"UPDATE invocations SET {', '.join(sets)} WHERE id=?", params)
                if dispatch is not None:
                    _add_to_outbox(conn, dispatch)
                if dead_letter is not None:
                    conn.execute(_INSERT_DEAD_LETTER, _dead_letter_values(dead_letter))
                fresh = conn.execute("SELECT * FROM invocations WHERE id=?", (invocation_id,)).fetchone()
                return _row_to_invocation(fresh, self._serializer)

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def update_invocation_fields(self, invocation_id: str, fields: dict[str, Any]) -> None:
        column_map = {
            "last_error": "last_error",
            "worker_id": "worker_id",
            "result_id": "result_id",
        }
        sets = []
        params: list[Any] = []
        for key, value in fields.items():
            column = column_map.get(key)
            if column is None:
                continue
            sets.append(f"{column}=?")
            params.append(value)
        if not sets:
            return
        sets.append("updated_at=?")
        params.append(utcnow().timestamp())
        params.append(invocation_id)

        def _write() -> None:
            self._db.execute(
                f"UPDATE invocations SET {', '.join(sets)} WHERE id=?", params
            )

        await self._db.run(_write)

    async def list_invocations(
        self, filter: InvocationFilter, *, limit: int = 50, offset: int = 0
    ) -> Page:
        clauses = []
        params: list[Any] = []
        if filter.status is not None:
            clauses.append("status=?")
            params.append(filter.status.value)
        if filter.statuses:
            clauses.append(f"status IN ({', '.join('?' * len(filter.statuses))})")
            params.extend(state.value for state in filter.statuses)
        if filter.task_name is not None:
            clauses.append("task_name=?")
            params.append(filter.task_name)
        if filter.queue is not None:
            clauses.append("queue=?")
            params.append(filter.queue)
        if filter.worker_id is not None:
            clauses.append("worker_id=?")
            params.append(filter.worker_id)
        if filter.tenant is not None:
            clauses.append("tenant=?")
            params.append(filter.tenant)
        if filter.correlation_id is not None:
            clauses.append("correlation_id=?")
            params.append(filter.correlation_id)
        if filter.schedule_id is not None:
            clauses.append("schedule_id=?")
            params.append(filter.schedule_id)
        if filter.workflow_id is not None:
            clauses.append("workflow_id=?")
            params.append(filter.workflow_id)
        if filter.tags:
            for tag in filter.tags:
                clauses.append("tags_json LIKE ?")
                params.append(f'%"{tag}"%')
        if filter.since is not None:
            clauses.append("created_at >= ?")
            params.append(to_utc(filter.since).timestamp())
        if filter.until is not None:
            clauses.append("created_at <= ?")
            params.append(to_utc(filter.until).timestamp())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        def _read() -> Page:
            total_row = self._db.query(f"SELECT COUNT(*) AS n FROM invocations {where}", params)
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                f"SELECT * FROM invocations {where} ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )
            items = [_row_to_invocation(row, self._serializer) for row in rows]
            return Page(items=items, total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    async def count_by_status(self, statuses: list[TaskState] | tuple[TaskState, ...]) -> dict[str, int]:
        wanted = [state.value for state in statuses]
        placeholders = ",".join("?" for _ in wanted)

        def _read() -> dict[str, int]:
            rows = self._db.query(
                f"SELECT status, COUNT(*) AS n FROM invocations WHERE status IN ({placeholders}) GROUP BY status",
                wanted,
            )
            counts = {row["status"]: int(row["n"]) for row in rows}
            for value in wanted:
                counts.setdefault(value, 0)
            return counts

        return await self._db.run(_read)

    async def insert_idempotent_invocation(
        self, invocation: TaskInvocation, *, key: str, expires_at: datetime
    ) -> TaskInvocation | None:
        row = _invocation_to_row(invocation, self._serializer)

        def _write() -> TaskInvocation | None:
            def txn(conn: sqlite3.Connection) -> TaskInvocation | None:
                now = _db_now(conn)
                existing = conn.execute(
                    "SELECT invocation_id FROM idempotency WHERE key=? AND expires_at > ?",
                    (key, now),
                ).fetchone()
                if existing is not None:
                    prior = conn.execute(
                        "SELECT * FROM invocations WHERE id=?", (existing["invocation_id"],)
                    ).fetchone()
                    return _row_to_invocation(prior, self._serializer) if prior else None
                columns = ", ".join(row)
                marks = ", ".join(f":{c}" for c in row)
                conn.execute(
                    f"INSERT OR REPLACE INTO invocations ({columns}) VALUES ({marks})",
                    dict(row),
                )
                # Any entry still present has expired (checked above): replace it.
                conn.execute(
                    "INSERT OR REPLACE INTO idempotency (key, invocation_id, expires_at) VALUES (?, ?, ?)",
                    (key, invocation.id, to_utc(expires_at).timestamp()),
                )
                return None

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def get_idempotent_invocation(self, key: str) -> TaskInvocation | None:
        def _read() -> TaskInvocation | None:
            entry = self._db.query(
                "SELECT invocation_id FROM idempotency WHERE key=? AND expires_at > ?",
                (key, utcnow().timestamp()),
            )
            if not entry:
                return None
            rows = self._db.query("SELECT * FROM invocations WHERE id=?", (entry[0]["invocation_id"],))
            return _row_to_invocation(rows[0], self._serializer) if rows else None

        return await self._db.run(_read)

    # -- executions ----------------------------------------------------------
    async def claim_invocation(self, execution: ExecutionRecord) -> TaskInvocation | None:
        def _write() -> TaskInvocation | None:
            def txn(conn: sqlite3.Connection) -> TaskInvocation | None:
                now_ts = _db_now(conn)
                cursor = conn.execute(
                    """UPDATE invocations
                       SET status='claimed', worker_id=?, attempts=?, updated_at=?
                       WHERE id=? AND (status='queued' OR (status='claimed' AND NOT EXISTS (
                           SELECT 1 FROM executions
                           WHERE invocation_id=? AND status='running' AND lease_expires > ?)))""",
                    (
                        execution.worker_id,
                        execution.attempt,
                        now_ts,
                        execution.invocation_id,
                        execution.invocation_id,
                        now_ts,
                    ),
                )
                if cursor.rowcount == 0:
                    return None
                _insert_execution(conn, execution)
                row = conn.execute(
                    "SELECT * FROM invocations WHERE id=?", (execution.invocation_id,)
                ).fetchone()
                return _row_to_invocation(row, self._serializer)

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def start_execution(self, record: ExecutionRecord) -> None:
        def _write() -> None:
            self._db.transaction(lambda conn: _insert_execution(conn, record))

        await self._db.run(_write)

    async def complete_execution(
        self,
        execution_id: str,
        *,
        fence: int,
        status: ExecutionStatus,
        error: str | None = None,
        exc_type: str | None = None,
        traceback: str | None = None,
        duration: float | None = None,
        result_ref: str | None = None,
        finished_at: datetime | None = None,
    ) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                cursor = conn.execute(
                    """UPDATE executions SET status=?, error=?, exc_type=?, traceback=?, duration=?,
                       result_ref=?, finished_at=? WHERE id=? AND fence=?""",
                    (
                        status.value,
                        error,
                        exc_type,
                        traceback,
                        duration,
                        result_ref,
                        (finished_at or utcnow()).timestamp(),
                        execution_id,
                        fence,
                    ),
                )
                return cursor.rowcount > 0

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def renew_execution_lease(
        self, execution_id: str, *, fence: int, lease_seconds: float
    ) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                cursor = conn.execute(
                    """UPDATE executions SET lease_expires=?
                       WHERE id=? AND fence=? AND status='running'""",
                    (_db_now(conn) + lease_seconds, execution_id, fence),
                )
                return cursor.rowcount > 0

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def get_execution_history(
        self, invocation_id: str, *, limit: int = 50, offset: int = 0
    ) -> Page:
        def _read() -> Page:
            total_row = self._db.query(
                "SELECT COUNT(*) AS n FROM executions WHERE invocation_id=?", (invocation_id,)
            )
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                "SELECT * FROM executions WHERE invocation_id=? ORDER BY started_at, id LIMIT ? OFFSET ?",
                (invocation_id, limit, offset),
            )
            return Page(items=[_row_to_execution(row) for row in rows], total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    async def requeue_expired_claims(
        self, *, now: datetime, lease_seconds: float
    ) -> list[ExecutionRecord]:
        def _write() -> list[ExecutionRecord]:
            def txn(conn: sqlite3.Connection) -> list[ExecutionRecord]:
                now_ts = _db_now(conn)
                rows = conn.execute(
                    """SELECT * FROM executions WHERE status='running'
                       AND lease_expires IS NOT NULL AND lease_expires <= ?""",
                    (now_ts,),
                ).fetchall()
                lost: list[ExecutionRecord] = []
                for row in rows:
                    record = _row_to_execution(row)
                    record.status = ExecutionStatus.LOST
                    record.finished_at = from_epoch(now_ts)
                    conn.execute(
                        "UPDATE executions SET status='lost', finished_at=? WHERE id=?",
                        (now_ts, record.id),
                    )
                    conn.execute(
                        """UPDATE invocations SET status='queued', worker_id=NULL, updated_at=?
                           WHERE id=? AND status IN ('claimed','running')""",
                        (now_ts, record.invocation_id),
                    )
                    lost.append(record)
                return lost

            return self._db.transaction(txn)

        return await self._db.run(_write)

    # -- schedules ------------------------------------------------------------
    async def save_schedule(self, record: ScheduleRecord) -> None:
        await self._write_schedule(record)

    async def save_scheduled_invocation(
        self, invocation: TaskInvocation, schedule: ScheduleRecord
    ) -> None:
        await self._write_schedule(schedule, invocation)

    async def _write_schedule(
        self, record: ScheduleRecord, invocation: TaskInvocation | None = None
    ) -> None:
        def _write() -> None:
            def txn(conn: sqlite3.Connection) -> None:
                existing = conn.execute(
                    "SELECT revision FROM schedules WHERE id=?", (record.id,)
                ).fetchone()
                if existing is not None and record.revision == int(existing["revision"]):
                    # Mutation without explicit revision bump: bump for the caller.
                    record.revision = int(existing["revision"]) + 1
                payload = _schedule_to_row(record, self._serializer)
                columns = ", ".join(payload)
                marks = ", ".join(f":{c}" for c in payload)
                conn.execute(
                    f"INSERT OR REPLACE INTO schedules ({columns}) VALUES ({marks})",
                    dict(payload),
                )
                if invocation is not None:
                    _insert_invocation(conn, _invocation_to_row(invocation, self._serializer))

            self._db.transaction(txn)

        await self._db.run(_write)

    async def compare_and_save_schedule(
        self, record: ScheduleRecord, *, expected_revision: int | None
    ) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                row = _schedule_to_row(record, self._serializer)
                if expected_revision is None:
                    marks = ", ".join(f":{c}" for c in row)
                    cursor = conn.execute(
                        f"INSERT OR IGNORE INTO schedules ({', '.join(row)}) VALUES ({marks})", row
                    )
                    return cursor.rowcount > 0
                row["revision"] = expected_revision + 1
                assigns = ", ".join(f"{c}=:{c}" for c in row if c not in _SCHEDULE_CLAIM_COLUMNS)
                cursor = conn.execute(
                    f"UPDATE schedules SET {assigns} WHERE id=:id AND revision=:expected_revision",
                    {**row, "expected_revision": expected_revision},
                )
                return cursor.rowcount > 0

            return bool(self._db.transaction(txn))

        saved: bool = await self._db.run(_write)
        if saved and expected_revision is not None:
            record.revision = expected_revision + 1
        return saved

    async def get_schedule(self, schedule_id: str) -> ScheduleRecord | None:
        def _read() -> ScheduleRecord | None:
            rows = self._db.query("SELECT * FROM schedules WHERE id=?", (schedule_id,))
            return _row_to_schedule(rows[0], self._serializer) if rows else None

        return await self._db.run(_read)

    async def list_schedules(
        self, *, status: ScheduleStatus | None = None, limit: int = 100, offset: int = 0
    ) -> Page:
        def _read() -> Page:
            params: list[Any] = []
            where = ""
            if status is not None:
                where = "WHERE status=?"
                params.append(status.value)
            total_row = self._db.query(f"SELECT COUNT(*) AS n FROM schedules {where}", params)
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                f"""SELECT * FROM schedules {where}
                    ORDER BY CASE WHEN next_run_at IS NULL THEN 1 ELSE 0 END, next_run_at
                    LIMIT ? OFFSET ?""",
                (*params, limit, offset),
            )
            return Page(
                items=[_row_to_schedule(row, self._serializer) for row in rows],
                total=total,
                offset=offset,
                limit=limit,
            )

        return await self._db.run(_read)

    async def update_schedule_status(self, schedule_id: str, status: ScheduleStatus) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                cursor = conn.execute(
                    """UPDATE schedules SET status=?, updated_at=?, revision=revision+1
                       WHERE id=?""",
                    (status.value, utcnow().timestamp(), schedule_id),
                )
                return cursor.rowcount > 0

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def delete_schedule(self, schedule_id: str) -> bool:
        def _write() -> bool:
            return self._db.execute("DELETE FROM schedules WHERE id=?", (schedule_id,)) > 0

        return await self._db.run(_write)

    async def claim_due_schedules(
        self, *, now: datetime, scheduler_id: str, lease_seconds: float, limit: int = 100
    ) -> list[ScheduleRecord]:
        def _claim() -> list[ScheduleRecord]:
            def txn(conn: sqlite3.Connection) -> list[ScheduleRecord]:
                now_ts = _db_now(conn)
                rows = conn.execute(
                    """SELECT * FROM schedules
                       WHERE status='active' AND next_run_at IS NOT NULL AND next_run_at <= ?
                         AND (locked_by IS NULL OR lease_expires IS NULL OR lease_expires <= ?)
                       ORDER BY next_run_at LIMIT ?""",
                    (now_ts, now_ts, limit),
                ).fetchall()
                claimed: list[ScheduleRecord] = []
                expires = now_ts + lease_seconds
                for row in rows:
                    conn.execute(
                        "UPDATE schedules SET locked_by=?, lease_expires=? WHERE id=?",
                        (scheduler_id, expires, row["id"]),
                    )
                    record = _row_to_schedule(row, self._serializer)
                    record.locked_by = scheduler_id
                    record.lease_expires_at = from_epoch(expires)
                    claimed.append(record)
                return claimed

            return self._db.transaction(txn)

        return await self._db.run(_claim)

    async def release_schedule_claim(
        self,
        schedule_id: str,
        *,
        scheduler_id: str,
        next_run_at: datetime,
        run_count: int,
        last_run_at: datetime,
        status: ScheduleStatus | None = None,
        expected_revision: int | None = None,
    ) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                guard = ""
                params: list[Any] = []
                if expected_revision is not None:
                    guard = " AND revision=?"
                    params.append(expected_revision)
                cursor = conn.execute(
                    f"""UPDATE schedules SET locked_by=NULL, lease_expires=NULL, next_run_at=?,
                       run_count=?, last_run_at=?, updated_at=?, revision=revision+1
                       WHERE id=? AND locked_by=?{guard}""",
                    (
                        to_utc(next_run_at).timestamp(),
                        run_count,
                        to_utc(last_run_at).timestamp(),
                        utcnow().timestamp(),
                        schedule_id,
                        scheduler_id,
                        *params,
                    ),
                )
                if status is not None and cursor.rowcount:
                    conn.execute(
                        "UPDATE schedules SET status=? WHERE id=?", (status.value, schedule_id)
                    )
                return cursor.rowcount > 0

            return self._db.transaction(txn)

        return await self._db.run(_write)

    # -- workers ----------------------------------------------------------------
    async def register_worker(self, record: WorkerRecord) -> None:
        def _write() -> None:
            self._db.execute(
                """INSERT OR REPLACE INTO workers
                   (id, hostname, pid, status, concurrency, queues_json, version, started_at,
                    last_heartbeat, capabilities_json) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    record.id,
                    record.hostname,
                    record.pid,
                    record.status,
                    record.concurrency,
                    json.dumps(list(record.queues)),
                    record.version,
                    record.started_at.timestamp() if record.started_at else None,
                    record.last_heartbeat.timestamp() if record.last_heartbeat else None,
                    json.dumps(record.capabilities or {}),
                ),
            )

        await self._db.run(_write)

    async def deregister_worker(self, worker_id: str) -> None:
        await self._db.run(
            lambda: self._db.execute(
                "UPDATE workers SET status='stopped' WHERE id=?", (worker_id,)
            )
        )

    async def heartbeat_worker(
        self, worker_id: str, *, at: datetime, status: str | None = None
    ) -> bool:
        def _write() -> bool:
            if status is not None:
                return (
                    self._db.execute(
                        "UPDATE workers SET last_heartbeat=?, status=? WHERE id=?",
                        (to_utc(at).timestamp(), status, worker_id),
                    )
                    > 0
                )
            return (
                self._db.execute(
                    "UPDATE workers SET last_heartbeat=? WHERE id=?",
                    (to_utc(at).timestamp(), worker_id),
                )
                > 0
            )

        return await self._db.run(_write)

    async def list_workers(self, *, limit: int = 100, offset: int = 0) -> Page:
        def _read() -> Page:
            total_row = self._db.query("SELECT COUNT(*) AS n FROM workers")
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                "SELECT * FROM workers ORDER BY started_at LIMIT ? OFFSET ?", (limit, offset)
            )
            return Page(items=[_row_to_worker(row) for row in rows], total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    async def find_lost_workers(
        self, *, heartbeat_timeout: float, now: datetime
    ) -> list[WorkerRecord]:
        def _write() -> list[WorkerRecord]:
            def txn(conn: sqlite3.Connection) -> list[WorkerRecord]:
                now_ts = _db_now(conn)
                rows = conn.execute(
                    """SELECT * FROM workers
                       WHERE status IN ('running','ready','starting')
                         AND (last_heartbeat IS NULL OR last_heartbeat < ?)""",
                    (now_ts - heartbeat_timeout,),
                ).fetchall()
                lost: list[WorkerRecord] = []
                for row in rows:
                    conn.execute(
                        "UPDATE workers SET status='lost' WHERE id=?", (row["id"],)
                    )
                    record = _row_to_worker(row)
                    record.status = "lost"
                    lost.append(record)
                return lost

            return self._db.transaction(txn)

        return await self._db.run(_write)

    # -- dead letters -------------------------------------------------------------
    async def save_dead_letter(self, record: DeadLetterRecord) -> None:
        await self._db.run(
            lambda: self._db.execute(_INSERT_DEAD_LETTER, _dead_letter_values(record))
        )

    async def list_dead_letters(
        self, *, limit: int = 50, offset: int = 0, archived: bool | None = False
    ) -> Page:
        def _read() -> Page:
            where = ""
            params: list[Any] = []
            if archived is not None:
                where = "WHERE archived=?"
                params.append(int(archived))
            total_row = self._db.query(
                f"SELECT COUNT(*) AS n FROM dead_letters {where}", params
            )
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                f"SELECT * FROM dead_letters {where} ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )
            return Page(items=[_row_to_dead_letter(row) for row in rows], total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    async def get_dead_letter(self, dead_letter_id: str) -> DeadLetterRecord | None:
        def _read() -> DeadLetterRecord | None:
            rows = self._db.query("SELECT * FROM dead_letters WHERE id=?", (dead_letter_id,))
            return _row_to_dead_letter(rows[0]) if rows else None

        return await self._db.run(_read)

    async def archive_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        def _write() -> bool:
            return (
                self._db.execute(
                    "UPDATE dead_letters SET archived=1, archived_at=? WHERE id=?",
                    (to_utc(now).timestamp(), dead_letter_id),
                )
                > 0
            )

        return await self._db.run(_write)

    async def discard_dead_letter(self, dead_letter_id: str) -> bool:
        def _write() -> bool:
            return self._db.execute("DELETE FROM dead_letters WHERE id=?", (dead_letter_id,)) > 0

        return await self._db.run(_write)

    async def resolve_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        def _write() -> bool:
            return (
                self._db.execute(
                    "UPDATE dead_letters SET resolved=1, resolved_at=? WHERE id=? AND resolved=0",
                    (to_utc(now).timestamp(), dead_letter_id),
                )
                > 0
            )

        return await self._db.run(_write)

    # -- audit log ------------------------------------------------------------------
    async def append_audit(self, record: AuditRecord) -> None:
        def _write() -> None:
            self._db.execute(
                """INSERT INTO audit_log (id, at, actor, action, target_type, target_id, details_json, tenant)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (
                    record.id,
                    (record.at or utcnow()).timestamp(),
                    record.actor,
                    record.action,
                    record.target_type,
                    record.target_id,
                    json.dumps(record.details or {}, default=str),
                    record.tenant,
                ),
            )

        await self._db.run(_write)

    async def list_audit(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        action: str | None = None,
        target_type: str | None = None,
        target_id: str | None = None,
        tenant: str | None = None,
    ) -> Page:
        clauses = []
        params: list[Any] = []
        if action is not None:
            clauses.append("action=?")
            params.append(action)
        if target_type is not None:
            clauses.append("target_type=?")
            params.append(target_type)
        if target_id is not None:
            clauses.append("target_id=?")
            params.append(target_id)
        if tenant is not None:
            clauses.append("tenant=?")
            params.append(tenant)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        def _read() -> Page:
            total_row = self._db.query(f"SELECT COUNT(*) AS n FROM audit_log {where}", params)
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                f"SELECT * FROM audit_log {where} ORDER BY at DESC, id LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )
            items = [
                AuditRecord(
                    id=row["id"],
                    at=from_epoch(row["at"]) if row["at"] else None,
                    actor=row["actor"],
                    action=row["action"],
                    target_type=row["target_type"],
                    target_id=row["target_id"],
                    details=json.loads(row["details_json"] or "{}"),
                    tenant=row["tenant"],
                )
                for row in rows
            ]
            return Page(items=items, total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    # -- checkpoints ------------------------------------------------------------------
    async def save_checkpoint(self, record: CheckpointRecord) -> None:
        def _write() -> None:
            self._db.execute(
                """INSERT OR REPLACE INTO checkpoints (invocation_id, task_name, version, payload_json, updated_at)
                   VALUES (?,?,?,?,?)""",
                (
                    record.invocation_id,
                    record.task_name,
                    record.version,
                    record.payload_json,
                    utcnow().timestamp(),
                ),
            )

        await self._db.run(_write)

    async def get_checkpoint(self, invocation_id: str) -> CheckpointRecord | None:
        def _read() -> CheckpointRecord | None:
            rows = self._db.query("SELECT * FROM checkpoints WHERE invocation_id=?", (invocation_id,))
            if not rows:
                return None
            row = rows[0]
            return CheckpointRecord(
                invocation_id=row["invocation_id"],
                task_name=row["task_name"],
                version=int(row["version"]),
                payload_json=row["payload_json"],
                updated_at=from_epoch(row["updated_at"]) if row["updated_at"] else None,
            )

        return await self._db.run(_read)

    async def delete_checkpoint(self, invocation_id: str) -> bool:
        def _write() -> bool:
            return (
                self._db.execute("DELETE FROM checkpoints WHERE invocation_id=?", (invocation_id,))
                > 0
            )

        return await self._db.run(_write)

    # -- application events --------------------------------------------------------------
    async def append_event(self, record: EventRecord) -> None:
        def _write() -> None:
            self._db.execute(
                """INSERT OR REPLACE INTO events
                   (id, event_type, payload_json, attributes_json, occurred_at, source, tenant,
                    version, correlation_id, dead_letter, delivery_error)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    record.id,
                    record.event_type,
                    record.payload_json,
                    record.attributes_json,
                    record.occurred_at.timestamp() if record.occurred_at else None,
                    record.source,
                    record.tenant,
                    record.version,
                    record.correlation_id,
                    int(record.dead_letter),
                    record.delivery_error,
                ),
            )

        await self._db.run(_write)

    async def get_event(self, event_id: str) -> EventRecord | None:
        def _read() -> EventRecord | None:
            rows = self._db.query("SELECT * FROM events WHERE id=?", (event_id,))
            return _row_to_event(rows[0]) if rows else None

        return await self._db.run(_read)

    async def list_events(
        self,
        *,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        dead_letter: bool | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Page:
        clauses = []
        params: list[Any] = []
        if event_type is not None:
            clauses.append("event_type=?")
            params.append(event_type)
        if since is not None:
            clauses.append("occurred_at >= ?")
            params.append(to_utc(since).timestamp())
        if until is not None:
            clauses.append("occurred_at <= ?")
            params.append(to_utc(until).timestamp())
        if dead_letter is not None:
            clauses.append("dead_letter=?")
            params.append(int(dead_letter))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        def _read() -> Page:
            total_row = self._db.query(f"SELECT COUNT(*) AS n FROM events {where}", params)
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                f"SELECT * FROM events {where} ORDER BY occurred_at, id LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )
            return Page(items=[_row_to_event(row) for row in rows], total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    async def mark_event_consumed(self, consumer: str, event_id: str) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO event_consumers (event_id, consumer) VALUES (?, ?)",
                    (event_id, consumer),
                )
                return cursor.rowcount > 0

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def list_event_consumers(self, event_id: str) -> list[str]:
        def _read() -> list[str]:
            rows = self._db.query(
                "SELECT consumer FROM event_consumers WHERE event_id=? ORDER BY consumer",
                (event_id,),
            )
            return [row["consumer"] for row in rows]

        return await self._db.run(_read)

    # -- workflows ------------------------------------------------------------------
    async def save_workflow_state(
        self,
        workflow_id: str,
        document: dict[str, Any],
        *,
        expected_revision: int | None = None,
    ) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                now_ts = _db_now(conn)
                existing = conn.execute(
                    "SELECT created_at, document_json FROM workflows WHERE id=?", (workflow_id,)
                ).fetchone()
                stored = json.loads(existing["document_json"]) if existing is not None else {}
                revision = int(stored.get("revision") or 0)
                if expected_revision is not None and (
                    existing is None or revision != expected_revision
                ):
                    return False
                created = existing["created_at"] if existing is not None else now_ts
                conn.execute(
                    """INSERT OR REPLACE INTO workflows (id, document_json, status, created_at, updated_at)
                       VALUES (?,?,?,?,?)""",
                    (
                        workflow_id,
                        dump_workflow_document({**document, "revision": revision + 1}),
                        document.get("status", "running"),
                        created,
                        now_ts,
                    ),
                )
                return True

            return bool(self._db.transaction(txn))

        return bool(await self._db.run(_write))

    async def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None:
        def _read() -> dict[str, Any] | None:
            rows = self._db.query("SELECT document_json FROM workflows WHERE id=?", (workflow_id,))
            if not rows:
                return None
            return load_workflow_document(rows[0]["document_json"])

        return await self._db.run(_read)

    async def list_workflows(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> Page:
        def _read() -> Page:
            params: list[Any] = []
            where = ""
            if status is not None:
                where = "WHERE status=?"
                params.append(status)
            total_row = self._db.query(f"SELECT COUNT(*) AS n FROM workflows {where}", params)
            total = int(total_row[0]["n"]) if total_row else 0
            rows = self._db.query(
                f"SELECT document_json FROM workflows {where} ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )
            return Page(items=[load_workflow_document(r["document_json"]) for r in rows], total=total, offset=offset, limit=limit)

        return await self._db.run(_read)

    async def iter_workflows(
        self, statuses: Sequence[str], *, batch_size: int = 100
    ) -> AsyncIterator[list[dict[str, Any]]]:
        # One statement per batch, so a workflow that moves between the statuses
        # is seen under one of them; one index range per status.
        ranges = " UNION ALL ".join(
            """SELECT * FROM (SELECT id, document_json FROM workflows
                              WHERE status=? AND id>? ORDER BY id LIMIT ?)"""
            for _ in statuses
        )

        def _read(after: str) -> list[sqlite3.Row]:
            params = [value for status in statuses for value in (status, after, batch_size)]
            return self._db.query(f"{ranges} ORDER BY id LIMIT ?", (*params, batch_size))

        after = ""
        while rows := await self._db.run(partial(_read, after)):
            after = rows[-1]["id"]
            yield [load_workflow_document(row["document_json"]) for row in rows]

    # -- outbox ---------------------------------------------------------------------
    async def consume_outbox(
        self,
        *,
        limit: int = 100,
        claimed_by: str | None = None,
        lease_seconds: float | None = None,
    ) -> list[OutboxRecord]:
        def _claim() -> list[OutboxRecord]:
            def txn(conn: sqlite3.Connection) -> list[OutboxRecord]:
                now_ts = _db_now(conn)
                rows = conn.execute(
                    """SELECT * FROM outbox
                       WHERE sent_at IS NULL
                         AND (claimed_by IS NULL OR lease_expires IS NULL OR lease_expires <= ?)
                       ORDER BY created_at LIMIT ?""",
                    (now_ts, limit),
                ).fetchall()
                if claimed_by is not None and lease_seconds is not None:
                    expires = now_ts + lease_seconds
                    for row in rows:
                        conn.execute(
                            "UPDATE outbox SET claimed_by=?, lease_expires=? WHERE id=?",
                            (claimed_by, expires, row["id"]),
                        )
                return [_row_to_outbox(row) for row in rows]

            return self._db.transaction(txn)

        return await self._db.run(_claim)

    async def mark_outbox_sent(self, outbox_ids: list[str] | tuple[str, ...]) -> None:
        def _write() -> None:
            now = utcnow().timestamp()
            for oid in outbox_ids:
                self._db.execute(
                    "UPDATE outbox SET sent_at=?, claimed_by=NULL, lease_expires=NULL WHERE id=?",
                    (now, oid),
                )

        await self._db.run(_write)

    async def record_outbox_failure(self, outbox_ids: Sequence[str], error: str) -> None:
        def _write() -> None:
            for oid in outbox_ids:
                self._db.execute(
                    """UPDATE outbox SET attempts=attempts+1, last_error=?,
                       claimed_by=NULL, lease_expires=NULL WHERE id=?""",
                    (error, oid),
                )

        await self._db.run(_write)

    async def recover_expired_outbox(self, *, now: datetime) -> list[OutboxRecord]:
        def _write() -> list[OutboxRecord]:
            def txn(conn: sqlite3.Connection) -> list[OutboxRecord]:
                now_ts = _db_now(conn)
                rows = conn.execute(
                    """SELECT * FROM outbox WHERE sent_at IS NULL
                       AND claimed_by IS NOT NULL AND lease_expires IS NOT NULL
                       AND lease_expires <= ?""",
                    (now_ts,),
                ).fetchall()
                for row in rows:
                    conn.execute(
                        "UPDATE outbox SET claimed_by=NULL, lease_expires=NULL WHERE id=?",
                        (row["id"],),
                    )
                return [_row_to_outbox(row) for row in rows]

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def count_unsent_outbox(self) -> int:
        def _read() -> int:
            rows = self._db.query("SELECT COUNT(*) AS n FROM outbox WHERE sent_at IS NULL")
            return int(rows[0]["n"]) if rows else 0

        return await self._db.run(_read)

    # -- maintenance -----------------------------------------------------------------
    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        def _write() -> dict[str, int]:
            now_ts = to_utc(now).timestamp()
            keys = self._db.query("SELECT key FROM idempotency WHERE expires_at <= ?", (now_ts,))
            self._db.execute("DELETE FROM idempotency WHERE expires_at <= ?", (now_ts,))
            sent = self._db.query(
                "SELECT id FROM outbox WHERE sent_at IS NOT NULL AND created_at < ?",
                (now_ts - 3600,),
            )
            self._db.execute(
                "DELETE FROM outbox WHERE sent_at IS NOT NULL AND created_at < ?",
                (now_ts - 3600,),
            )
            self._db.execute(
                "DELETE FROM results WHERE expires_at IS NOT NULL AND expires_at <= ?", (now_ts,)
            )
            self._db.execute(_PURGE_RATE_EVENTS, {"now": now_ts})
            return {"idempotency_keys": len(keys), "outbox_rows": len(sent)}

        return await self._db.run(_write)

    async def delete_finished_invocations(
        self, *, before: datetime, limit: int = 200, cursor: str | None = None
    ) -> tuple[list[str], str | None]:
        after = cursor or ""

        def _write() -> tuple[list[str], str | None]:
            page = self._db.query(
                "SELECT id FROM invocations WHERE id > ? ORDER BY id LIMIT ?", (after, limit)
            )
            if not page:
                return [], None
            last = page[-1]["id"]

            def deletable(conn: sqlite3.Connection) -> list[str]:
                rows = conn.execute(
                    _SELECT_DELETABLE, (after, last, to_utc(before).timestamp(), _db_now(conn))
                ).fetchall()
                if not rows:
                    return []
                schedules = conn.execute(
                    """SELECT options_json FROM schedules WHERE status NOT IN ('completed', 'deleted')
                       AND options_json LIKE '%invocation_id%'"""
                )
                needed = {json.loads(s["options_json"]).get("invocation_id") for s in schedules}
                return [row["id"] for row in rows if row["id"] not in needed]

            def txn(conn: sqlite3.Connection) -> list[str]:
                ids = deletable(conn)
                for table, column in (
                    ("executions", "invocation_id"),
                    ("checkpoints", "invocation_id"),
                    ("results", "invocation_id"),
                    ("invocations", "id"),
                ):
                    conn.executemany(f"DELETE FROM {table} WHERE {column}=?", [(i,) for i in ids])
                return ids

            # Most pages have nothing to delete and need no write lock.
            with self._db._lock:
                found = deletable(self._db._conn)
            deleted = self._db.transaction(txn) if found else []
            return deleted, last if len(page) == limit else None

        return await self._db.run(_write)


# ====================================================================== #
# Results
# ====================================================================== #
class SQLiteResultStore:
    """Durable result storage with retention/expiry."""

    def __init__(self, path: str | Path = "taskflow.sqlite3") -> None:
        self._db = _DB(path)

    async def connect(self) -> None:
        await asyncio.sleep(0)

    async def close(self) -> None:
        self._db.close()

    async def save_result(self, record: ResultRecord) -> None:
        def _write() -> None:
            self._db.execute(
                """INSERT OR REPLACE INTO results (invocation_id, payload, format, result_type, created_at, expires_at)
                   VALUES (?,?,?,?,?,?)""",
                (
                    record.invocation_id,
                    sqlite3.Binary(record.payload),
                    record.format,
                    record.result_type,
                    record.created_at.timestamp() if record.created_at else utcnow().timestamp(),
                    record.expires_at.timestamp() if record.expires_at else None,
                ),
            )

        await self._db.run(_write)

    async def get_result(self, invocation_id: str) -> ResultRecord | None:
        def _read() -> ResultRecord | None:
            rows = self._db.query("SELECT * FROM results WHERE invocation_id=?", (invocation_id,))
            if not rows:
                return None
            row = rows[0]
            return ResultRecord(
                invocation_id=row["invocation_id"],
                payload=bytes(row["payload"]),
                format=row["format"],
                result_type=row["result_type"],
                created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
                expires_at=from_epoch(row["expires_at"]) if row["expires_at"] else None,
            )

        return await self._db.run(_read)

    async def delete_result(self, invocation_id: str) -> None:
        await self._db.run(
            lambda: self._db.execute("DELETE FROM results WHERE invocation_id=?", (invocation_id,))
        )

    async def delete_results(self, invocation_ids: Sequence[str]) -> None:
        def _write() -> None:
            self._db.transaction(
                lambda conn: conn.executemany(
                    "DELETE FROM results WHERE invocation_id=?", [(i,) for i in invocation_ids]
                )
            )

        await self._db.run(_write)

    async def purge_expired(self, now: datetime) -> int:
        def _write() -> int:
            return self._db.execute(
                "DELETE FROM results WHERE expires_at IS NOT NULL AND expires_at <= ?",
                (to_utc(now).timestamp(),),
            )

        return await self._db.run(_write)

    async def health(self) -> dict[str, Any]:
        def _check() -> dict[str, Any]:
            self._db.query("SELECT 1")
            return {"healthy": True, "backend": "sqlite"}

        return await self._db.run(_check)


# ====================================================================== #
# Coordination primitives
# ====================================================================== #
class SQLiteCoordination:
    """Atomic coordination primitives on SQLite (transactional)."""

    def __init__(self, path: str | Path = "taskflow.sqlite3") -> None:
        self._db = _DB(path)

    async def connect(self) -> None:
        await asyncio.sleep(0)

    async def close(self) -> None:
        self._db.close()

    async def now(self) -> datetime:
        def _read() -> datetime:
            with self._db._lock:
                return from_epoch(_db_now(self._db._conn))

        return await self._db.run(_read)

    async def health(self) -> dict[str, Any]:
        return {"healthy": True, "backend": "sqlite", "distributed": True}

    def capabilities(self) -> dict[str, Any]:
        return {"distributed": True}

    async def acquire_lock(
        self, key: str, *, owner: str, ttl: float, now: datetime
    ) -> Any | None:
        def _write() -> Any | None:
            def txn(conn: sqlite3.Connection) -> Any | None:
                now_ts = _db_now(conn)
                row = conn.execute("SELECT owner, fence, expires FROM locks WHERE key=?", (key,)).fetchone()
                if row is not None and row["owner"] is not None and row["expires"] is not None and row["expires"] > now_ts:
                    return None
                # The fence counter persists across release: monotonic tokens.
                current_fence = int(row["fence"]) if row is not None else 0
                new_fence = current_fence + 1
                expires = now_ts + ttl
                conn.execute(
                    "INSERT OR REPLACE INTO locks (key, owner, fence, expires) VALUES (?,?,?,?)",
                    (key, owner, new_fence, expires),
                )
                from taskflow.backends.base import FenceToken

                return FenceToken(key=key, owner=owner, fence=new_fence, expires_at=from_epoch(expires))

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def release_lock(self, key: str, *, owner: str, fence: int) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                # Keep the row so the fence counter stays monotonic.
                cursor = conn.execute(
                    """UPDATE locks SET owner=NULL, expires=NULL
                       WHERE key=? AND owner=? AND fence=?""",
                    (key, owner, fence),
                )
                return cursor.rowcount > 0

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def renew_lock(
        self, key: str, *, owner: str, fence: int, ttl: float, now: datetime
    ) -> datetime | None:
        def _write() -> datetime | None:
            def txn(conn: sqlite3.Connection) -> datetime | None:
                now_ts = _db_now(conn)
                cursor = conn.execute(
                    "UPDATE locks SET expires=? WHERE key=? AND owner=? AND fence=? AND expires > ?",
                    (now_ts + ttl, key, owner, fence, now_ts),
                )
                if cursor.rowcount == 0:
                    return None
                return from_epoch(now_ts + ttl)

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def incr_window_counter(
        self, key: str, *, window: float, now: datetime, amount: int = 1
    ) -> int:
        def _write() -> int:
            def txn(conn: sqlite3.Connection) -> int:
                now_ts = _db_now(conn)
                bucket = str(int(now_ts // window))
                expires = (int(now_ts // window) + 1) * window
                conn.execute(
                    """INSERT INTO counters (name, bucket, value, expires) VALUES (?,?,?,?)
                       ON CONFLICT(name, bucket) DO UPDATE SET value = value + ?""",
                    (key, bucket, amount, expires, amount),
                )
                conn.execute("DELETE FROM counters WHERE expires <= ?", (now_ts,))
                row = conn.execute(
                    "SELECT value FROM counters WHERE name=? AND bucket=?", (key, bucket)
                ).fetchone()
                return int(row["value"])

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def record_and_count(
        self, key: str, *, window: float, now: datetime, limit_hint: int = 0
    ) -> int:
        def _write() -> int:
            def txn(conn: sqlite3.Connection) -> int:
                now_ts = _db_now(conn)
                conn.execute(
                    "DELETE FROM rate_events WHERE name=? AND ts <= ?", (key, now_ts - window)
                )
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM rate_events WHERE name=? AND ts > ?",
                    (key, now_ts - window),
                ).fetchone()
                count = int(row["n"]) + 1
                if not 0 < limit_hint < count:
                    conn.execute(
                        "INSERT INTO rate_events (name, ts, expires) VALUES (?,?,?)",
                        (key, now_ts, now_ts + window),
                    )
                return count

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def token_bucket_take(
        self, key: str, *, capacity: int, refill_rate: float, now: datetime, cost: int = 1
    ) -> tuple[bool, float]:
        def _write() -> tuple[bool, float]:
            def txn(conn: sqlite3.Connection) -> tuple[bool, float]:
                now_ts = _db_now(conn)
                row = conn.execute("SELECT tokens, last_ts FROM token_buckets WHERE key=?", (key,)).fetchone()
                tokens, last = (
                    (float(row["tokens"]), float(row["last_ts"])) if row else (float(capacity), now_ts)
                )
                tokens = min(float(capacity), tokens + (now_ts - last) * refill_rate)
                if tokens >= cost:
                    tokens -= cost
                    wait = 0.0
                    allowed = True
                else:
                    needed = cost - tokens
                    wait = needed / refill_rate if refill_rate > 0 else float("inf")
                    allowed = False
                conn.execute(
                    "INSERT OR REPLACE INTO token_buckets (key, tokens, last_ts) VALUES (?,?,?)",
                    (key, tokens, now_ts),
                )
                return allowed, wait

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def lease_set_add(self, key: str, member: str, *, ttl: float, now: datetime) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                now_ts = _db_now(conn)
                conn.execute("DELETE FROM lease_sets WHERE expires <= ?", (now_ts,))
                row = conn.execute(
                    "SELECT expires FROM lease_sets WHERE key=? AND member=?", (key, member)
                ).fetchone()
                if row is not None and row["expires"] > now_ts:
                    return False
                conn.execute(
                    "INSERT OR REPLACE INTO lease_sets (key, member, expires) VALUES (?,?,?)",
                    (key, member, now_ts + ttl),
                )
                return True

            return self._db.transaction(txn)

        return await self._db.run(_write)

    async def lease_set_remove(self, key: str, member: str) -> bool:
        def _write() -> bool:
            return (
                self._db.execute("DELETE FROM lease_sets WHERE key=? AND member=?", (key, member))
                > 0
            )

        return await self._db.run(_write)

    async def lease_set_try_add(
        self, key: str, member: str, *, limit: int, ttl: float, now: datetime
    ) -> bool:
        def _write() -> bool:
            def txn(conn: sqlite3.Connection) -> bool:
                now_ts = _db_now(conn)
                conn.execute("DELETE FROM lease_sets WHERE expires <= ?", (now_ts,))
                cursor = conn.execute(
                    """INSERT OR IGNORE INTO lease_sets (key, member, expires)
                       SELECT ?, ?, ?
                       WHERE (SELECT COUNT(*) FROM lease_sets WHERE key=?) < ?""",
                    (key, member, now_ts + ttl, key, limit),
                )
                return cursor.rowcount > 0

            return bool(self._db.transaction(txn))

        return bool(await self._db.run(_write))

    async def lease_set_renew(
        self, leases: Sequence[tuple[str, str]], *, ttl: float, now: datetime
    ) -> None:
        def _write() -> None:
            def txn(conn: sqlite3.Connection) -> None:
                expires = _db_now(conn) + ttl
                conn.executemany(
                    "UPDATE lease_sets SET expires=? WHERE key=? AND member=?",
                    [(expires, key, member) for key, member in leases],
                )

            self._db.transaction(txn)

        await self._db.run(_write)

    async def lease_set_count(self, key: str, *, now: datetime) -> int:
        def _read() -> int:
            def txn(conn: sqlite3.Connection) -> int:
                now_ts = _db_now(conn)
                conn.execute("DELETE FROM lease_sets WHERE expires <= ?", (now_ts,))
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM lease_sets WHERE key=?", (key,)
                ).fetchone()
                return int(row["n"])

            return self._db.transaction(txn)

        return await self._db.run(_read)

    async def lease_set_has(self, key: str, member: str, *, now: datetime) -> bool:
        def _read() -> bool:
            rows = self._db.query(
                "SELECT expires FROM lease_sets WHERE key=? AND member=?",
                (key, member),
            )
            return bool(rows) and float(rows[0]["expires"]) > to_utc(now).timestamp()

        return await self._db.run(_read)

    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        def _write() -> dict[str, int]:
            now_ts = to_utc(now).timestamp()
            self._db.execute("DELETE FROM lease_sets WHERE expires <= ?", (now_ts,))
            self._db.execute("DELETE FROM counters WHERE expires <= ?", (now_ts,))
            self._db.execute(_PURGE_RATE_EVENTS, {"now": now_ts})
            return {"cleaned": 3}

        return await self._db.run(_write)


# ====================================================================== #
# Row <-> model helpers
# ====================================================================== #
def _insert_invocation(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    columns = ", ".join(row)
    marks = ", ".join(f":{c}" for c in row)
    conn.execute(f"INSERT OR REPLACE INTO invocations ({columns}) VALUES ({marks})", dict(row))


def _invocation_to_row(invocation: TaskInvocation, serializer: JSONSerializer) -> dict[str, Any]:
    return {
        "id": invocation.id,
        "task_name": invocation.task_name,
        "args_json": serializer.serialize(list(invocation.args)).decode("utf-8"),
        "kwargs_json": serializer.serialize(invocation.kwargs).decode("utf-8"),
        "queue": invocation.queue,
        "priority": invocation.priority,
        "status": invocation.status.value,
        "created_at": invocation.created_at.timestamp() if invocation.created_at else None,
        "scheduled_at": invocation.scheduled_at.timestamp() if invocation.scheduled_at else None,
        "started_at": invocation.started_at.timestamp() if invocation.started_at else None,
        "finished_at": invocation.finished_at.timestamp() if invocation.finished_at else None,
        "attempts": invocation.attempts,
        "max_attempts": invocation.max_attempts,
        "timeout": invocation.timeout,
        "worker_id": invocation.worker_id,
        "correlation_id": invocation.correlation_id,
        "idempotency_key": invocation.idempotency_key,
        "tenant": invocation.tenant,
        "tags_json": json.dumps(list(invocation.tags)),
        "headers_json": json.dumps(invocation.headers or {}),
        "workflow_id": invocation.workflow_id,
        "parent_task_id": invocation.parent_task_id,
        "schedule_id": invocation.schedule_id,
        "scheduled_fire_time": (
            invocation.scheduled_fire_time.timestamp() if invocation.scheduled_fire_time else None
        ),
        "next_retry_at": invocation.next_retry_at.timestamp() if invocation.next_retry_at else None,
        "last_error": invocation.last_error,
        "result_id": invocation.result_id,
        "updated_at": invocation.updated_at.timestamp() if invocation.updated_at else None,
    }


def _row_to_invocation(row: sqlite3.Row, serializer: JSONSerializer) -> TaskInvocation:
    next_retry = row["next_retry_at"]
    return TaskInvocation(
        id=row["id"],
        task_name=row["task_name"],
        args=tuple(serializer.deserialize_arguments(row["args_json"], list)),
        kwargs=serializer.deserialize_arguments(row["kwargs_json"], dict),
        queue=row["queue"],
        priority=int(row["priority"]),
        status=TaskState(row["status"]),
        created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
        scheduled_at=from_epoch(row["scheduled_at"]) if row["scheduled_at"] else None,
        started_at=from_epoch(row["started_at"]) if row["started_at"] else None,
        finished_at=from_epoch(row["finished_at"]) if row["finished_at"] else None,
        attempts=int(row["attempts"]),
        max_attempts=int(row["max_attempts"]),
        timeout=row["timeout"],
        worker_id=row["worker_id"],
        correlation_id=row["correlation_id"],
        idempotency_key=row["idempotency_key"],
        tenant=row["tenant"],
        tags=tuple(json.loads(row["tags_json"] or "[]")),
        headers=json.loads(row["headers_json"] or "{}"),
        workflow_id=row["workflow_id"],
        parent_task_id=row["parent_task_id"],
        schedule_id=row["schedule_id"] if "schedule_id" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
        scheduled_fire_time=(
            from_epoch(row["scheduled_fire_time"]) if row["scheduled_fire_time"] else None
        ),
        next_retry_at=from_epoch(next_retry) if next_retry else None,
        last_error=row["last_error"],
        result_id=row["result_id"],
        updated_at=from_epoch(row["updated_at"]) if row["updated_at"] else None,
    )


def _row_to_execution(row: sqlite3.Row) -> ExecutionRecord:
    return ExecutionRecord(
        id=row["id"],
        invocation_id=row["invocation_id"],
        attempt=int(row["attempt"]),
        status=ExecutionStatus(row["status"]),
        worker_id=row["worker_id"],
        started_at=from_epoch(row["started_at"]) if row["started_at"] else None,
        finished_at=from_epoch(row["finished_at"]) if row["finished_at"] else None,
        duration=row["duration"],
        result_ref=row["result_ref"],
        error=row["error"],
        exc_type=row["exc_type"],
        traceback=row["traceback"],
        fence=int(row["fence"]),
        lease_expires_at=from_epoch(row["lease_expires"]) if row["lease_expires"] else None,
    )


#: Written by claims and releases only.
_SCHEDULE_CLAIM_COLUMNS = frozenset({"id", "locked_by", "lease_expires"})


def _schedule_to_row(record: ScheduleRecord, serializer: JSONSerializer) -> dict[str, Any]:
    return {
        "id": record.id,
        "task_name": record.task_name,
        "args_json": serializer.serialize(list(record.args)).decode("utf-8"),
        "kwargs_json": serializer.serialize(record.kwargs).decode("utf-8"),
        "trigger_json": json.dumps(record.trigger, default=str),
        "timezone": record.timezone,
        "status": record.status.value,
        "misfire_policy": record.misfire_policy,
        "queue": record.queue,
        "priority": record.priority,
        "max_runs": record.max_runs,
        "start_at": record.start_at.timestamp() if record.start_at else None,
        "end_at": record.end_at.timestamp() if record.end_at else None,
        "next_run_at": record.next_run_at.timestamp() if record.next_run_at else None,
        "last_run_at": record.last_run_at.timestamp() if record.last_run_at else None,
        "run_count": record.run_count,
        "locked_by": record.locked_by,
        "lease_expires": record.lease_expires_at.timestamp() if record.lease_expires_at else None,
        "created_at": record.created_at.timestamp() if record.created_at else None,
        "updated_at": utcnow().timestamp(),
        "correlation_id": record.correlation_id,
        "tags_json": json.dumps(list(record.tags)),
        "description": record.description,
        "options_json": json.dumps(record.options or {}, default=str),
        "revision": record.revision,
        "overlap_policy": record.overlap_policy,
        "tenant": record.tenant,
    }


def _row_to_schedule(row: sqlite3.Row, serializer: JSONSerializer) -> ScheduleRecord:
    return ScheduleRecord(
        id=row["id"],
        task_name=row["task_name"],
        args=tuple(serializer.deserialize_arguments(row["args_json"], list)),
        kwargs=serializer.deserialize_arguments(row["kwargs_json"], dict),
        trigger=json.loads(row["trigger_json"]),
        timezone=row["timezone"],
        status=ScheduleStatus(row["status"]),
        misfire_policy=row["misfire_policy"],
        queue=row["queue"],
        priority=int(row["priority"]),
        max_runs=row["max_runs"],
        start_at=from_epoch(row["start_at"]) if row["start_at"] else None,
        end_at=from_epoch(row["end_at"]) if row["end_at"] else None,
        next_run_at=from_epoch(row["next_run_at"]) if row["next_run_at"] is not None else None,
        last_run_at=from_epoch(row["last_run_at"]) if row["last_run_at"] else None,
        run_count=int(row["run_count"]),
        locked_by=row["locked_by"],
        lease_expires_at=from_epoch(row["lease_expires"]) if row["lease_expires"] else None,
        created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
        updated_at=from_epoch(row["updated_at"]) if row["updated_at"] else None,
        correlation_id=row["correlation_id"],
        tags=tuple(json.loads(row["tags_json"] or "[]")),
        description=row["description"],
        options=json.loads(row["options_json"] or "{}"),
        revision=int(row["revision"]) if "revision" in row.keys() else 0,  # noqa: SIM118 - sqlite3.Row keys()
        overlap_policy=(
            row["overlap_policy"] if "overlap_policy" in row.keys() else "allow"  # noqa: SIM118 - sqlite3.Row keys()
        ),
        tenant=row["tenant"] if "tenant" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
    )


def _row_to_worker(row: sqlite3.Row) -> WorkerRecord:
    return WorkerRecord(
        id=row["id"],
        hostname=row["hostname"],
        pid=int(row["pid"]),
        status=row["status"],
        concurrency=int(row["concurrency"]),
        queues=tuple(json.loads(row["queues_json"] or "[]")),
        version=row["version"] or "",
        started_at=from_epoch(row["started_at"]) if row["started_at"] else None,
        last_heartbeat=from_epoch(row["last_heartbeat"]) if row["last_heartbeat"] else None,
        capabilities=json.loads(row["capabilities_json"] or "{}"),
    )


_INSERT_DEAD_LETTER = """INSERT OR REPLACE INTO dead_letters
    (id, invocation_id, task_name, queue, error, exc_type, attempts, created_at,
    resolved, resolved_at, classification, args_json, kwargs_json,
    archived, archived_at, tenant)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""


def _dead_letter_values(record: DeadLetterRecord) -> tuple[Any, ...]:
    return (
        record.id,
        record.invocation_id,
        record.task_name,
        record.queue,
        record.error,
        record.exc_type,
        record.attempts,
        record.created_at.timestamp() if record.created_at else None,
        int(record.resolved),
        record.resolved_at.timestamp() if record.resolved_at else None,
        record.classification,
        record.args_json,
        record.kwargs_json,
        int(record.archived),
        record.archived_at.timestamp() if record.archived_at else None,
        record.tenant,
    )


def _add_to_outbox(conn: sqlite3.Connection, message: TaskMessage) -> None:
    from taskflow.dispatcher.dispatcher import message_to_json

    conn.execute(
        """INSERT INTO outbox (id, invocation_id, message_json, created_at, sent_at)
           VALUES (?, ?, ?, ?, NULL)""",
        (new_id("out"), message.invocation_id, message_to_json(message), utcnow().timestamp()),
    )


def _row_to_dead_letter(row: sqlite3.Row) -> DeadLetterRecord:
    return DeadLetterRecord(
        id=row["id"],
        invocation_id=row["invocation_id"],
        task_name=row["task_name"],
        queue=row["queue"],
        error=row["error"],
        exc_type=row["exc_type"],
        attempts=int(row["attempts"]),
        created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
        payload_ref=None,
        resolved=bool(row["resolved"]),
        resolved_at=from_epoch(row["resolved_at"]) if row["resolved_at"] else None,
        classification=row["classification"] if "classification" in row.keys() else "exhausted",  # noqa: SIM118 - sqlite3.Row keys()
        args_json=row["args_json"] if "args_json" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
        kwargs_json=row["kwargs_json"] if "kwargs_json" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
        archived=bool(row["archived"]) if "archived" in row.keys() else False,  # noqa: SIM118 - sqlite3.Row keys()
        archived_at=from_epoch(row["archived_at"]) if row["archived_at"] else None,
        tenant=row["tenant"] if "tenant" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
    )


def _insert_execution(conn: sqlite3.Connection, record: ExecutionRecord) -> None:
    """Store *record*, ending earlier claims, inside the caller's transaction."""
    conn.execute(
        """UPDATE executions SET status='lost', finished_at=?
           WHERE invocation_id=? AND status='running' AND id<>?""",
        (_db_now(conn), record.invocation_id, record.id),
    )
    conn.execute(
        """INSERT OR REPLACE INTO executions
           (id, invocation_id, attempt, status, worker_id, started_at, finished_at, duration,
            result_ref, error, exc_type, traceback, fence, lease_expires)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            record.id,
            record.invocation_id,
            record.attempt,
            record.status.value,
            record.worker_id,
            record.started_at.timestamp() if record.started_at else None,
            record.finished_at.timestamp() if record.finished_at else None,
            record.duration,
            record.result_ref,
            record.error,
            record.exc_type,
            record.traceback,
            record.fence,
            record.lease_expires_at.timestamp() if record.lease_expires_at else None,
        ),
    )


def _row_to_outbox(row: sqlite3.Row) -> OutboxRecord:
    return OutboxRecord(
        id=row["id"],
        invocation_id=row["invocation_id"],
        message_json=row["message_json"],
        created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
        sent_at=from_epoch(row["sent_at"]) if row["sent_at"] else None,
        claimed_by=row["claimed_by"] if "claimed_by" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
        lease_expires_at=from_epoch(row["lease_expires"]) if row["lease_expires"] else None,
        attempts=int(row["attempts"]) if "attempts" in row.keys() else 0,  # noqa: SIM118 - sqlite3.Row keys()
        last_error=row["last_error"] if "last_error" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row keys()
    )


def _row_to_event(row: sqlite3.Row) -> EventRecord:
    return EventRecord(
        id=row["id"],
        event_type=row["event_type"],
        payload_json=row["payload_json"],
        attributes_json=row["attributes_json"],
        occurred_at=from_epoch(row["occurred_at"]) if row["occurred_at"] else None,
        source=row["source"],
        tenant=row["tenant"],
        version=int(row["version"]),
        correlation_id=row["correlation_id"],
        dead_letter=bool(row["dead_letter"]),
        delivery_error=row["delivery_error"],
    )
