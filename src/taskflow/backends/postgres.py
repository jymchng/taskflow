"""PostgreSQL backend: transactional persistence, queueing and coordination.

Scope (PRD 18.4): durable distributed deployments, transactional task
management, persistent scheduling. Requires ``psycopg[binary,pool]``
(``pip install aiotaskflow[postgres]``) and PostgreSQL 14+.

Atomicity comes from real transactions:

* queue claims use ``FOR UPDATE SKIP LOCKED`` so concurrent workers never
  double-claim;
* schedule claims run in ``BEGIN`` transactions with row locking;
* idempotency uses a UNIQUE constraint + ``ON CONFLICT DO NOTHING``;
* the transactional outbox is a real table written in the same transaction
  as the invocation record.

Timestamps use the database clock (``now()``) in claim predicates, tolerating
clock drift between worker hosts (PRD 2.5).
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import datetime, timedelta
from typing import Any

from taskflow._utils import from_epoch, new_id, new_token, to_utc, utcnow
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import ClaimedMessage, LeaseInfo, QueueStats, TaskMessage
from taskflow.core.states import ExecutionStatus, ScheduleStatus, TaskState
from taskflow.exceptions import BackendUnavailableError, MessageNotFoundError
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
from taskflow.secrets import redact_url
from taskflow.serialization.json_serializer import JSONSerializer

__all__ = [
    "PostgresCoordination",
    "PostgresPersistence",
    "PostgresQueue",
    "PostgresResultStore",
]

_DDL = """
CREATE TABLE IF NOT EXISTS tf_messages (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    task_name TEXT NOT NULL,
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 0,
    payload BYTEA NOT NULL,
    format TEXT NOT NULL DEFAULT 'json',
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    ready_at DOUBLE PRECISION,
    created_at DOUBLE PRECISION NOT NULL,
    delivery_count INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'ready',
    lease_token TEXT,
    lease_expires DOUBLE PRECISION,
    fence INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS tf_messages_claim_idx ON tf_messages (queue, state, priority DESC, id);

CREATE TABLE IF NOT EXISTS tf_invocations (
    id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    args_json TEXT NOT NULL DEFAULT '[]',
    kwargs_json TEXT NOT NULL DEFAULT '{}',
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    created_at DOUBLE PRECISION,
    scheduled_at DOUBLE PRECISION,
    started_at DOUBLE PRECISION,
    finished_at DOUBLE PRECISION,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 1,
    timeout DOUBLE PRECISION,
    worker_id TEXT,
    correlation_id TEXT,
    idempotency_key TEXT,
    tenant TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    headers_json TEXT NOT NULL DEFAULT '{}',
    workflow_id TEXT,
    parent_task_id TEXT,
    schedule_id TEXT,
    scheduled_fire_time DOUBLE PRECISION,
    next_retry_at DOUBLE PRECISION,
    last_error TEXT,
    result_id TEXT,
    updated_at DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS tf_inv_status_idx ON tf_invocations (status, queue);
CREATE INDEX IF NOT EXISTS tf_inv_task_idx ON tf_invocations (task_name);
CREATE INDEX IF NOT EXISTS tf_inv_corr_idx ON tf_invocations (correlation_id);

CREATE TABLE IF NOT EXISTS tf_executions (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    status TEXT NOT NULL,
    worker_id TEXT,
    started_at DOUBLE PRECISION,
    finished_at DOUBLE PRECISION,
    duration DOUBLE PRECISION,
    result_ref TEXT,
    error TEXT,
    exc_type TEXT,
    traceback TEXT,
    fence INTEGER NOT NULL DEFAULT 0,
    lease_expires DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS tf_exec_inv_idx ON tf_executions (invocation_id);
CREATE INDEX IF NOT EXISTS tf_exec_running_idx ON tf_executions (status, lease_expires);

CREATE TABLE IF NOT EXISTS tf_schedules (
    id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    args_json TEXT NOT NULL DEFAULT '[]',
    kwargs_json TEXT NOT NULL DEFAULT '{}',
    trigger_json JSONB NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    status TEXT NOT NULL DEFAULT 'active',
    misfire_policy TEXT NOT NULL DEFAULT 'fire_once',
    queue TEXT NOT NULL DEFAULT 'default',
    priority INTEGER NOT NULL DEFAULT 0,
    max_runs INTEGER,
    start_at DOUBLE PRECISION,
    end_at DOUBLE PRECISION,
    next_run_at DOUBLE PRECISION,
    last_run_at DOUBLE PRECISION,
    run_count INTEGER NOT NULL DEFAULT 0,
    locked_by TEXT,
    lease_expires DOUBLE PRECISION,
    created_at DOUBLE PRECISION,
    updated_at DOUBLE PRECISION,
    correlation_id TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    description TEXT,
    options_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    revision INTEGER NOT NULL DEFAULT 0,
    overlap_policy TEXT NOT NULL DEFAULT 'allow',
    tenant TEXT
);
CREATE INDEX IF NOT EXISTS tf_sched_due_idx ON tf_schedules (status, next_run_at);

CREATE TABLE IF NOT EXISTS tf_workers (
    id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    pid INTEGER NOT NULL,
    status TEXT NOT NULL,
    concurrency INTEGER NOT NULL DEFAULT 1,
    queues_json TEXT NOT NULL DEFAULT '[]',
    version TEXT NOT NULL DEFAULT '',
    started_at DOUBLE PRECISION,
    last_heartbeat DOUBLE PRECISION,
    capabilities_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS tf_results (
    invocation_id TEXT PRIMARY KEY,
    payload BYTEA NOT NULL,
    format TEXT NOT NULL DEFAULT 'json',
    result_type TEXT NOT NULL,
    created_at DOUBLE PRECISION,
    expires_at DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS tf_results_expiry_idx ON tf_results (expires_at);

CREATE TABLE IF NOT EXISTS tf_dead_letters (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    task_name TEXT NOT NULL,
    queue TEXT NOT NULL,
    error TEXT NOT NULL,
    exc_type TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    created_at DOUBLE PRECISION,
    resolved BOOLEAN NOT NULL DEFAULT FALSE,
    resolved_at DOUBLE PRECISION,
    classification TEXT NOT NULL DEFAULT 'exhausted',
    args_json TEXT,
    kwargs_json TEXT,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    archived_at DOUBLE PRECISION,
    tenant TEXT
);

CREATE TABLE IF NOT EXISTS tf_idempotency (
    key TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS tf_outbox (
    id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    message_json TEXT NOT NULL,
    created_at DOUBLE PRECISION,
    sent_at DOUBLE PRECISION,
    claimed_by TEXT,
    lease_expires DOUBLE PRECISION,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS tf_outbox_pending_idx ON tf_outbox (sent_at);

CREATE TABLE IF NOT EXISTS tf_audit_log (
    id TEXT PRIMARY KEY,
    at DOUBLE PRECISION,
    actor TEXT NOT NULL DEFAULT 'system',
    action TEXT NOT NULL,
    target_type TEXT NOT NULL DEFAULT '',
    target_id TEXT NOT NULL DEFAULT '',
    details_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    tenant TEXT
);
CREATE INDEX IF NOT EXISTS tf_audit_target_idx ON tf_audit_log (target_type, target_id);

CREATE TABLE IF NOT EXISTS tf_checkpoints (
    invocation_id TEXT PRIMARY KEY,
    task_name TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    payload_json TEXT NOT NULL DEFAULT '{}',
    updated_at DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS tf_events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    attributes_json TEXT NOT NULL DEFAULT '{}',
    occurred_at DOUBLE PRECISION,
    source TEXT NOT NULL DEFAULT 'application',
    tenant TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    correlation_id TEXT,
    dead_letter BOOLEAN NOT NULL DEFAULT FALSE,
    delivery_error TEXT
);
CREATE INDEX IF NOT EXISTS tf_events_type_idx ON tf_events (event_type, occurred_at);

CREATE TABLE IF NOT EXISTS tf_event_consumers (
    event_id TEXT NOT NULL,
    consumer TEXT NOT NULL,
    PRIMARY KEY (event_id, consumer)
);

-- Additive migration for databases created before schema v2.
ALTER TABLE tf_schedules ADD COLUMN IF NOT EXISTS revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tf_schedules ADD COLUMN IF NOT EXISTS overlap_policy TEXT NOT NULL DEFAULT 'allow';
ALTER TABLE tf_schedules ADD COLUMN IF NOT EXISTS tenant TEXT;
ALTER TABLE tf_invocations ADD COLUMN IF NOT EXISTS schedule_id TEXT;
-- For the overlap check of every fire: the unfinished runs of one schedule.
CREATE INDEX IF NOT EXISTS tf_inv_schedule_idx ON tf_invocations (schedule_id, status);
ALTER TABLE tf_invocations ADD COLUMN IF NOT EXISTS scheduled_fire_time DOUBLE PRECISION;
ALTER TABLE tf_outbox ADD COLUMN IF NOT EXISTS claimed_by TEXT;
ALTER TABLE tf_outbox ADD COLUMN IF NOT EXISTS lease_expires DOUBLE PRECISION;
ALTER TABLE tf_outbox ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tf_outbox ADD COLUMN IF NOT EXISTS last_error TEXT;
ALTER TABLE tf_dead_letters ADD COLUMN IF NOT EXISTS classification TEXT NOT NULL DEFAULT 'exhausted';
ALTER TABLE tf_dead_letters ADD COLUMN IF NOT EXISTS args_json TEXT;
ALTER TABLE tf_dead_letters ADD COLUMN IF NOT EXISTS kwargs_json TEXT;
ALTER TABLE tf_dead_letters ADD COLUMN IF NOT EXISTS archived BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE tf_dead_letters ADD COLUMN IF NOT EXISTS archived_at DOUBLE PRECISION;
ALTER TABLE tf_dead_letters ADD COLUMN IF NOT EXISTS tenant TEXT;

CREATE TABLE IF NOT EXISTS tf_workflows (
    id TEXT PRIMARY KEY,
    document_json JSONB NOT NULL,
    status TEXT NOT NULL,
    created_at DOUBLE PRECISION,
    updated_at DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS tf_workflows_status_idx ON tf_workflows (status, id);

CREATE TABLE IF NOT EXISTS tf_locks (
    key TEXT PRIMARY KEY,
    owner TEXT,
    fence INTEGER NOT NULL DEFAULT 0,
    expires DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS tf_counters (
    name TEXT NOT NULL,
    bucket TEXT NOT NULL,
    value INTEGER NOT NULL DEFAULT 0,
    expires DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (name, bucket)
);

CREATE TABLE IF NOT EXISTS tf_rate_events (
    name TEXT NOT NULL,
    ts DOUBLE PRECISION NOT NULL,
    expires DOUBLE PRECISION
);
-- Additive migration: the end of each event's own window (NULL in older rows).
ALTER TABLE tf_rate_events ADD COLUMN IF NOT EXISTS expires DOUBLE PRECISION;
CREATE INDEX IF NOT EXISTS tf_rate_events_idx ON tf_rate_events (name, ts);

CREATE TABLE IF NOT EXISTS tf_token_buckets (
    key TEXT PRIMARY KEY,
    tokens DOUBLE PRECISION NOT NULL,
    last_ts DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS tf_lease_sets (
    key TEXT NOT NULL,
    member TEXT NOT NULL,
    expires DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (key, member)
);
"""


# Earlier versions stored checkpoints and events as JSONB, which refuses NaN and
# "\u0000" and rewrites some numbers. Their instances work with TEXT columns too.
_JSON_TEXT_COLUMNS = {
    "tf_checkpoints": ("payload_json",),
    "tf_events": ("payload_json", "attributes_json"),
}

# What one statement of _DDL creates: a table, an index, or a column of a table.
_CREATES = re.compile(
    r"(?:CREATE (?:TABLE|INDEX)|ALTER TABLE (?P<table>\w+) ADD COLUMN) IF NOT EXISTS (?P<name>\w+)"
)


class _PGBase:
    """Shared asyncpg/psycopg pool lifecycle."""

    def __init__(
        self,
        dsn: str = "postgresql://localhost:5432/taskflow",
        *,
        pool_size: int = 10,
        pool: Any | None = None,
    ) -> None:
        self._dsn = dsn
        self._pool_size = pool_size
        self._pool = pool
        self._owns_pool = pool is None
        self._serializer = JSONSerializer(allow_all=True)

    async def _connect_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        try:
            from psycopg.rows import dict_row
            from psycopg_pool import AsyncConnectionPool
        except ImportError as exc:
            raise BackendUnavailableError(
                "the postgres backend requires psycopg: pip install aiotaskflow[postgres]"
            ) from exc
        pool = AsyncConnectionPool(
            self._dsn,
            min_size=1,
            max_size=self._pool_size,
            open=False,
            kwargs={"row_factory": dict_row},
        )
        try:
            await pool.open(wait=True, timeout=15.0)
        except Exception as exc:
            raise BackendUnavailableError(
                f"cannot reach PostgreSQL at {redact_url(self._dsn)}: {exc}"
            ) from exc
        self._pool = pool
        return pool

    async def close(self) -> None:
        if self._owns_pool and self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _execute(self, sql: str, params: Sequence[Any] = ()) -> str:
        pool = await self._connect_pool()
        async with pool.connection() as conn:
            cursor = await conn.execute(sql, tuple(params))
            status = cursor.statusmessage or ""
            await conn.commit()
            return status

    async def _fetchone(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        pool = await self._connect_pool()
        async with pool.connection() as conn:
            cursor = conn.cursor()
            await cursor.execute(sql, tuple(params))
            row = await cursor.fetchone()
            await conn.commit()
            return row

    async def _fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        pool = await self._connect_pool()
        async with pool.connection() as conn:
            cursor = conn.cursor()
            await cursor.execute(sql, tuple(params))
            rows = await cursor.fetchall()
            await conn.commit()
            return rows

    async def _transaction(self, fn: Callable[[Any], Any]) -> Any:
        pool = await self._connect_pool()
        async with pool.connection() as conn, conn.transaction():
            cursor = conn.cursor()
            return await fn(cursor)

    def _row_factory(self, cursor: Any) -> Callable[[Any], dict[str, Any]]:
        def _make(row: Any) -> dict[str, Any]:
            if row is None:
                return {}
            return {desc.name: row[index] for index, desc in enumerate(cursor.description)}

        return _make


# Finished invocations of one range of ids that nothing needs any more, except that
# workflows are checked separately. GREATEST: a cancel does not set finished_at, and
# a retried invocation keeps the old one until it finishes again.
_SELECT_DELETABLE = """SELECT i.id, i.workflow_id FROM tf_invocations i
    WHERE i.id > %s AND i.id <= %s AND i.status = ANY(%s)
      AND GREATEST(i.finished_at, i.updated_at, i.created_at) < %s
      AND NOT EXISTS (SELECT 1 FROM tf_idempotency k
                      WHERE k.key = i.idempotency_key AND k.invocation_id = i.id
                        AND k.expires_at > (SELECT EXTRACT(EPOCH FROM now())))
      AND NOT EXISTS (SELECT 1 FROM tf_dead_letters d
                      WHERE d.invocation_id = i.id AND NOT d.resolved)
      AND NOT EXISTS (SELECT 1 FROM tf_schedules s
                      WHERE s.options_json ->> 'invocation_id' = i.id
                        AND s.status NOT IN ('completed', 'deleted'))
    FOR UPDATE OF i SKIP LOCKED"""

# How long an upgrade waits for a table that others use, in seconds. Everybody else
# who needs the table waits behind it, so the start fails rather than going on.
_TABLE_WAIT_SECONDS = 30
# How long a start waits for another instance's upgrade, which may be rewriting a
# large table. That blocks nobody.
_UPGRADE_WAIT_SECONDS = 1800


class _PGSchema:
    @staticmethod
    async def ensure(pool: Any) -> None:
        """Create what is missing in the schema, one statement per transaction.

        Even with IF NOT EXISTS, a statement locks its table before it finds that
        there is nothing to do, so an up-to-date schema gets no statement at all.
        A transaction that collects such locks deadlocks with the work of running
        instances; these hold one at a time.
        """
        async with pool.connection() as conn:
            while await _PGSchema._missing(conn):
                # Instances that start together take turns, so look again.
                await _PGSchema._within(
                    conn,
                    _UPGRADE_WAIT_SECONDS,
                    "SELECT pg_advisory_xact_lock(hashtextextended('taskflow:schema', 0))",
                    "another instance is still upgrading the PostgreSQL schema",
                )
                for statement in (await _PGSchema._missing(conn))[:1]:
                    await _PGSchema._within(
                        conn,
                        _TABLE_WAIT_SECONDS,
                        statement,
                        "cannot upgrade the PostgreSQL schema: another transaction uses the table",
                    )
                await conn.commit()

    @staticmethod
    async def _within(conn: Any, seconds: float, statement: str, problem: str) -> None:
        """Run *statement*, waiting at most *seconds* for its lock."""
        from psycopg.errors import LockNotAvailable

        await conn.execute(f"SET LOCAL lock_timeout = {int(seconds * 1000)}")
        try:
            await conn.execute(statement)
        except LockNotAvailable as exc:
            raise BackendUnavailableError(
                f"{problem} (waited {seconds:g} s)",
                hint="start it again when long transactions, such as a backup, have ended",
                context={"statement": " ".join(statement.split())[:200]},
            ) from exc

    @staticmethod
    async def _missing(conn: Any) -> list[str]:
        """The statements this database still needs, in order."""
        cursor = await conn.execute(
            """SELECT NULL AS parent, relname AS name, NULL AS type
                 FROM pg_class WHERE relnamespace = current_schema()::regnamespace
               UNION ALL
               SELECT c.relname, a.attname, format_type(a.atttypid, NULL)
                 FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
                WHERE c.relnamespace = current_schema()::regnamespace
                  AND a.attnum > 0 AND NOT a.attisdropped"""
        )
        found = {(row["parent"], row["name"]): row["type"] for row in await cursor.fetchall()}
        needed = []
        for statement in _DDL.split(";"):
            creates = _CREATES.search(statement)
            if creates and (creates["table"], creates["name"]) not in found:
                needed.append(statement)
        for table, columns in _JSON_TEXT_COLUMNS.items():
            changes = [
                f"ALTER {column} DROP DEFAULT, ALTER {column} TYPE TEXT USING {column}::text, "
                f"ALTER {column} SET DEFAULT '{{}}'"
                for column in columns
                if found.get((table, column)) == "jsonb"
            ]
            if changes:
                needed.append(f"ALTER TABLE {table} {', '.join(changes)}")
        return needed


class PostgresQueue(_PGBase):
    """Durable queue on PostgreSQL with SKIP LOCKED claims."""

    def __init__(
        self,
        dsn: str = "postgresql://localhost:5432/taskflow",
        *,
        pool_size: int = 10,
        default_lease_seconds: float = 300.0,
        pool: Any | None = None,
    ) -> None:
        super().__init__(dsn, pool_size=pool_size, pool=pool)
        self._lease = default_lease_seconds
        self._paused: set[str] = set()

    async def connect(self) -> None:
        pool = await self._connect_pool()
        await _PGSchema.ensure(pool)

    async def now(self) -> datetime:
        row = await self._fetchone("SELECT EXTRACT(EPOCH FROM now()) AS ts")
        return from_epoch(float(row["ts"])) if row else utcnow()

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
        try:
            row = await self._fetchone("SELECT 1 AS ok")
            return {"healthy": bool(row), "backend": "postgres"}
        except Exception as exc:
            return {"healthy": False, "backend": "postgres", "error": str(exc)}

    async def enqueue(self, message: TaskMessage) -> None:
        created = to_utc(message.created_at or utcnow()).timestamp()
        ready = to_utc(message.ready_at).timestamp() if message.ready_at else None
        state = "delayed" if ready is not None and ready > created else "ready"
        await self._execute(
            """INSERT INTO tf_messages
               (id, invocation_id, task_name, queue, priority, attempt, payload, format,
                headers, ready_at, created_at, delivery_count, state)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s)
               ON CONFLICT (id) DO UPDATE SET state=EXCLUDED.state, ready_at=EXCLUDED.ready_at""",
            (
                message.id,
                message.invocation_id,
                message.task_name,
                message.queue,
                message.priority,
                message.attempt,
                psycopg_binary(message.payload),
                message.format,
                json.dumps(message.headers or {}),
                ready,
                created,
                message.delivery_count,
                state,
            ),
        )

    async def dequeue(
        self,
        *,
        queues: list[str] | tuple[str, ...],
        timeout: float | None = None,
        lease_seconds: float = 300.0,
    ) -> ClaimedMessage | None:
        deadline = asyncio.get_running_loop().time() + timeout if timeout is not None else None
        while True:
            claimed = await self._try_claim(queues, lease_seconds)
            if claimed is not None:
                return claimed
            remaining = 0.05
            if deadline is not None:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    return None
            await asyncio.sleep(min(0.05, max(remaining, 0.0)) or 0.05)

    async def _try_claim(
        self, queues: list[str] | tuple[str, ...], lease_seconds: float
    ) -> ClaimedMessage | None:
        candidates = [q for q in queues if q not in self._paused]
        if not candidates:
            return None

        async def txn(cursor: Any) -> dict[str, Any] | None:
            await cursor.execute(
                """UPDATE tf_messages m SET state='in_flight', lease_token=%s,
                       lease_expires=(SELECT EXTRACT(EPOCH FROM now())) + %s,
                       fence = m.fence + 1, delivery_count = m.delivery_count + 1
                   WHERE m.id = (
                       SELECT id FROM tf_messages
                       WHERE state IN ('ready', 'delayed') AND queue = ANY(%s)
                         AND (ready_at IS NULL OR ready_at <= (SELECT EXTRACT(EPOCH FROM now())))
                       ORDER BY priority DESC, id LIMIT 1
                       FOR UPDATE SKIP LOCKED)
                   RETURNING m.*, m.fence AS claim_fence""",
                (new_token(), lease_seconds, list(candidates)),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            data = _describe(cursor, row)
            return {
                "row": data,
                "fence": int(data["claim_fence"]),
                "token": None,  # token re-read below via row
            }

        result = await self._transaction(txn)
        if result is None:
            return None
        data = result["row"]
        message = _row_to_message(data)
        lease = LeaseInfo(
            token=str(data.get("lease_token") or ""),
            expires_at=from_epoch(float(data["lease_expires"])),
            fence=result["fence"],
        )
        return ClaimedMessage(message=message, lease=lease)

    async def renew_lease(self, claimed: ClaimedMessage, *, lease_seconds: float) -> datetime:
        row = await self._fetchone(
            """UPDATE tf_messages SET lease_expires=(SELECT EXTRACT(EPOCH FROM now())) + %s
               WHERE id=%s AND lease_token=%s AND state='in_flight'
               RETURNING lease_expires""",
            (lease_seconds, claimed.message.id, claimed.lease.token),
        )
        if row is None:
            raise MessageNotFoundError(f"message {claimed.message.id} lease lost")
        return from_epoch(float(row["lease_expires"]))

    async def acknowledge(
        self, message_id: str, *, queue: str, claim: ClaimedMessage | None = None
    ) -> None:
        # The same delete, with the same claim check, as dropping a message.
        await self.reject(message_id, queue=queue, claim=claim)

    async def reject(
        self,
        message_id: str,
        *,
        queue: str,
        requeue: bool = False,
        delay: float | None = None,
        claim: ClaimedMessage | None = None,
    ) -> None:
        owned = "WHERE id=%s AND queue=%s AND state='in_flight'"
        owner: tuple[Any, ...] = (message_id, queue)
        if claim is not None:
            owned += " AND lease_token=%s"
            owner = (*owner, claim.lease.token)
        if not requeue:
            status = await self._execute(f"DELETE FROM tf_messages {owned}", owner)
        elif delay:
            status = await self._execute(
                f"""UPDATE tf_messages SET state='delayed',
                    ready_at=(SELECT EXTRACT(EPOCH FROM now())) + %s, lease_token=NULL, lease_expires=NULL
                    {owned}""",
                (delay, *owner),
            )
        else:
            status = await self._execute(
                f"UPDATE tf_messages SET state='ready', lease_token=NULL, lease_expires=NULL {owned}",
                owner,
            )
        if _update_count(status) == 0:
            raise MessageNotFoundError(f"message {message_id} is not in flight for this claim")

    async def recover_expired(self) -> int:
        status = await self._execute(
            """UPDATE tf_messages SET state='ready', lease_token=NULL, lease_expires=NULL,
               delivery_count = delivery_count + 1
               WHERE state='in_flight' AND lease_expires IS NOT NULL
                 AND lease_expires <= (SELECT EXTRACT(EPOCH FROM now()))"""
        )
        return _update_count(status)

    async def purge(self, queue: str) -> int:
        status = await self._execute("DELETE FROM tf_messages WHERE queue=%s", (queue,))
        return _update_count(status)

    async def pause(self, queue: str) -> None:
        self._paused.add(queue)

    async def resume(self, queue: str) -> None:
        self._paused.discard(queue)

    async def stats(self, queue: str) -> QueueStats:
        rows = await self._fetchall(
            "SELECT state, COUNT(*) AS n FROM tf_messages WHERE queue=%s GROUP BY state", (queue,)
        )
        counts = {row["state"]: int(row["n"]) for row in rows}
        return QueueStats(
            name=queue,
            ready=counts.get("ready", 0),
            delayed=counts.get("delayed", 0),
            in_flight=counts.get("in_flight", 0),
            paused=queue in self._paused,
        )

    async def depths(self, queues: list[str] | tuple[str, ...]) -> dict[str, int]:
        rows = await self._fetchall(
            "SELECT queue, COUNT(*) AS n FROM tf_messages WHERE queue = ANY(%s) GROUP BY queue",
            (list(queues),),
        )
        found = {row["queue"]: int(row["n"]) for row in rows}
        return {q: found.get(q, 0) for q in queues}


# ====================================================================== #
# Persistence
# ====================================================================== #
class PostgresPersistence(_PGBase):
    """Transactional persistence on PostgreSQL."""

    def __init__(
        self,
        dsn: str = "postgresql://localhost:5432/taskflow",
        *,
        pool_size: int = 10,
        pool: Any | None = None,
    ) -> None:
        super().__init__(dsn, pool_size=pool_size, pool=pool)

    async def connect(self) -> None:
        pool = await self._connect_pool()
        await _PGSchema.ensure(pool)

    async def now(self) -> datetime:
        row = await self._fetchone("SELECT EXTRACT(EPOCH FROM now()) AS ts")
        return from_epoch(float(row["ts"])) if row else utcnow()

    def capabilities(self) -> PersistenceCapabilities:
        return PersistenceCapabilities(
            transactions=True,
            atomic_claim=True,
            outbox=True,
            migrations=True,
            durable=True,
            distributed=True,
            json_queries=True,
            dead_letter=True,
            idempotency=True,
            fenced_transitions=True,
            transition_effects=True,
            retention=True,
        )

    async def health(self) -> dict[str, Any]:
        try:
            row = await self._fetchone("SELECT 1 AS ok")
            return {"healthy": bool(row), "backend": "postgres"}
        except Exception as exc:
            return {"healthy": False, "backend": "postgres", "error": str(exc)}

    async def save_invocation(
        self, invocation: TaskInvocation, *, dispatch: TaskMessage | None = None
    ) -> None:
        row = _invocation_to_row(invocation, self._serializer)
        columns = list(row)
        placeholders = ", ".join(["%s"] * len(columns))
        assigns = ", ".join(f"{c}=EXCLUDED.{c}" for c in columns if c != "id")
        values = list(row.values())
        if dispatch is not None:
            values_with_outbox = [*values, *_outbox_values(dispatch)]
            await self._transaction(
                _write_invocation_with_outbox(columns, placeholders, assigns, values_with_outbox)
            )
        else:
            await self._execute(
                f"""INSERT INTO tf_invocations ({', '.join(columns)}) VALUES ({placeholders})
                    ON CONFLICT (id) DO UPDATE SET {assigns}""",
                values,
            )

    async def get_invocation(self, invocation_id: str) -> TaskInvocation | None:
        row = await self._fetchone("SELECT * FROM tf_invocations WHERE id=%s", (invocation_id,))
        return _row_to_invocation(row, self._serializer) if row else None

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
        sets: list[str] = ["status=%s", "updated_at=(SELECT EXTRACT(EPOCH FROM now()))"]
        params: list[Any] = [to_status.value]
        if worker_id is not None:
            sets.append("worker_id=%s")
            params.append(worker_id)
        if started_at is not None:
            sets.append("started_at=%s")
            params.append(to_utc(started_at).timestamp())
        if finished_at is not None:
            sets.append("finished_at=%s")
            params.append(to_utc(finished_at).timestamp())
        if attempts is not None:
            sets.append("attempts=%s")
            params.append(attempts)
        if next_retry_at is not None:
            sets.append("next_retry_at=%s")
            params.append(to_utc(next_retry_at).timestamp())
        if last_error is not None:
            sets.append("last_error=%s")
            params.append(last_error)
        if result_id is not None:
            sets.append("result_id=%s")
            params.append(result_id)
        if headers is not None:
            sets.append("headers_json=%s")
            params.append(json.dumps(headers))
        if scheduled_at is not None:
            sets.append("scheduled_at=%s")
            params.append(to_utc(scheduled_at).timestamp())

        owned = ""
        owner_params: tuple[Any, ...] = ()
        if owner is not None:
            owned = """AND EXISTS (SELECT 1 FROM tf_executions
                       WHERE id=%s AND fence=%s AND status='running')"""
            owner_params = (owner.execution_id, owner.fence)

        async def txn(cursor: Any) -> TaskInvocation | None:
            if owner is not None:
                # Lock first: the UPDATE then reads the execution in a fresh
                # snapshot, after any concurrent claim or recovery committed.
                await cursor.execute(
                    "SELECT 1 FROM tf_invocations WHERE id=%s FOR UPDATE", (invocation_id,)
                )
            await cursor.execute(
                f"""UPDATE tf_invocations SET {', '.join(sets)}
                    WHERE id=%s AND status = ANY(%s) {owned}
                    RETURNING *""",
                (*params, invocation_id, expected, *owner_params),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            updated = _row_to_invocation(_describe(cursor, row), self._serializer)
            if dispatch is not None:
                await cursor.execute(_INSERT_OUTBOX, _outbox_values(dispatch))
            if dead_letter is not None:
                await cursor.execute(_INSERT_DEAD_LETTER, _dead_letter_values(dead_letter))
            return updated

        return await self._transaction(txn)

    async def update_invocation_fields(self, invocation_id: str, fields: dict[str, Any]) -> None:
        allowed = {"last_error", "worker_id", "result_id"}
        sets = [f"{k}=%s" for k in fields if k in allowed]
        params = [v for k, v in fields.items() if k in allowed]
        if not sets:
            return
        sets.append("updated_at=(SELECT EXTRACT(EPOCH FROM now()))")
        await self._execute(
            f"UPDATE tf_invocations SET {', '.join(sets)} WHERE id=%s", (*params, invocation_id)
        )

    async def list_invocations(
        self, filter: InvocationFilter, *, limit: int = 50, offset: int = 0
    ) -> Page:
        clauses: list[str] = []
        params: list[Any] = []
        if filter.status is not None:
            clauses.append("status=%s")
            params.append(filter.status.value)
        if filter.statuses:
            clauses.append("status = ANY(%s)")
            params.append([state.value for state in filter.statuses])
        if filter.task_name is not None:
            clauses.append("task_name=%s")
            params.append(filter.task_name)
        if filter.queue is not None:
            clauses.append("queue=%s")
            params.append(filter.queue)
        if filter.worker_id is not None:
            clauses.append("worker_id=%s")
            params.append(filter.worker_id)
        if filter.tenant is not None:
            clauses.append("tenant=%s")
            params.append(filter.tenant)
        if filter.correlation_id is not None:
            clauses.append("correlation_id=%s")
            params.append(filter.correlation_id)
        if filter.schedule_id is not None:
            clauses.append("schedule_id=%s")
            params.append(filter.schedule_id)
        if filter.workflow_id is not None:
            clauses.append("workflow_id=%s")
            params.append(filter.workflow_id)
        if filter.tags:
            for tag in filter.tags:
                clauses.append("tags_json LIKE %s")
                params.append(f'%"{tag}"%')
        if filter.since is not None:
            clauses.append("created_at >= %s")
            params.append(to_utc(filter.since).timestamp())
        if filter.until is not None:
            clauses.append("created_at <= %s")
            params.append(to_utc(filter.until).timestamp())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        total_row = await self._fetchone(f"SELECT COUNT(*) AS n FROM tf_invocations {where}", params)
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            f"""SELECT * FROM tf_invocations {where}
                ORDER BY created_at DESC, id LIMIT %s OFFSET %s""",
            (*params, limit, offset),
        )
        items = [_row_to_invocation(row, self._serializer) for row in rows]
        return Page(items=items, total=total, offset=offset, limit=limit)

    async def count_by_status(self, statuses: list[TaskState] | tuple[TaskState, ...]) -> dict[str, int]:
        rows = await self._fetchall(
            "SELECT status, COUNT(*) AS n FROM tf_invocations WHERE status = ANY(%s) GROUP BY status",
            ([s.value for s in statuses],),
        )
        counts = {row["status"]: int(row["n"]) for row in rows}
        for state in statuses:
            counts.setdefault(state.value, 0)
        return counts

    async def insert_idempotent_invocation(
        self, invocation: TaskInvocation, *, key: str, expires_at: datetime
    ) -> TaskInvocation | None:
        row = _invocation_to_row(invocation, self._serializer)
        columns = list(row)
        placeholders = ", ".join(["%s"] * len(columns))
        assigns = ", ".join(f"{c}=EXCLUDED.{c}" for c in columns if c != "id")

        async def txn(cursor: Any) -> TaskInvocation | None:
            await cursor.execute(
                # Take the key when it is free or expired. The row lock makes
                # concurrent callers re-check the expiry after the winner commits.
                """INSERT INTO tf_idempotency AS k (key, invocation_id, expires_at) VALUES (%s,%s,%s)
                   ON CONFLICT (key) DO UPDATE SET invocation_id=EXCLUDED.invocation_id,
                       expires_at=EXCLUDED.expires_at
                   WHERE k.expires_at <= (SELECT EXTRACT(EPOCH FROM now()))""",
                (key, invocation.id, to_utc(expires_at).timestamp()),
            )
            if cursor.rowcount == 0:
                await cursor.execute(
                    """SELECT i.* FROM tf_invocations i
                       JOIN tf_idempotency k ON k.invocation_id = i.id
                       WHERE k.key=%s AND k.expires_at > (SELECT EXTRACT(EPOCH FROM now()))""",
                    (key,),
                )
                existing = await cursor.fetchone()
                return _row_to_invocation(_describe(cursor, existing), self._serializer) if existing else None
            await cursor.execute(
                f"""INSERT INTO tf_invocations ({', '.join(columns)}) VALUES ({placeholders})
                    ON CONFLICT (id) DO UPDATE SET {assigns}""",
                list(row.values()),
            )
            return None

        return await self._transaction(txn)

    async def get_idempotent_invocation(self, key: str) -> TaskInvocation | None:
        row = await self._fetchone(
            """SELECT i.* FROM tf_invocations i
               JOIN tf_idempotency k ON k.invocation_id = i.id
               WHERE k.key=%s AND k.expires_at > (SELECT EXTRACT(EPOCH FROM now()))""",
            (key,),
        )
        return _row_to_invocation(row, self._serializer) if row else None

    # -- executions ----------------------------------------------------------
    async def claim_invocation(self, execution: ExecutionRecord) -> TaskInvocation | None:
        async def txn(cursor: Any) -> TaskInvocation | None:
            # Executions first, then the invocation: recovery locks them in this
            # order too. The UPDATE then reads both in a fresh snapshot.
            await cursor.execute(
                """SELECT 1 FROM tf_executions
                   WHERE invocation_id=%s AND status='running' FOR UPDATE""",
                (execution.invocation_id,),
            )
            await cursor.execute(
                "SELECT 1 FROM tf_invocations WHERE id=%s FOR UPDATE", (execution.invocation_id,)
            )
            await cursor.execute(
                """UPDATE tf_invocations i
                   SET status='claimed', worker_id=%s, attempts=%s,
                       updated_at=(SELECT EXTRACT(EPOCH FROM now()))
                   WHERE id=%s AND (status='queued' OR (status='claimed' AND NOT EXISTS (
                       SELECT 1 FROM tf_executions e
                       WHERE e.invocation_id=i.id AND e.status='running'
                         AND e.lease_expires > (SELECT EXTRACT(EPOCH FROM now())))))
                   RETURNING *""",
                (execution.worker_id, execution.attempt, execution.invocation_id),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            updated = _row_to_invocation(_describe(cursor, row), self._serializer)
            await _insert_execution(cursor, execution)
            return updated

        return await self._transaction(txn)

    async def start_execution(self, record: ExecutionRecord) -> None:
        async def txn(cursor: Any) -> None:
            # Serializes concurrent starts, so each one sees the previous claim.
            await cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (record.invocation_id,)
            )
            await _insert_execution(cursor, record)

        await self._transaction(txn)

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
        status_msg = await self._execute(
            """UPDATE tf_executions SET status=%s, error=%s, exc_type=%s, traceback=%s,
               duration=%s, result_ref=%s, finished_at=%s
               WHERE id=%s AND fence=%s""",
            (
                status.value,
                error,
                exc_type,
                traceback,
                duration,
                result_ref,
                to_utc(finished_at or utcnow()).timestamp(),
                execution_id,
                fence,
            ),
        )
        return _update_count(status_msg) > 0

    async def renew_execution_lease(
        self, execution_id: str, *, fence: int, lease_seconds: float
    ) -> bool:
        status = await self._execute(
            """UPDATE tf_executions
               SET lease_expires=(SELECT EXTRACT(EPOCH FROM now())) + %s
               WHERE id=%s AND fence=%s AND status='running'""",
            (lease_seconds, execution_id, fence),
        )
        return _update_count(status) > 0

    async def get_execution_history(
        self, invocation_id: str, *, limit: int = 50, offset: int = 0
    ) -> Page:
        total_row = await self._fetchone(
            "SELECT COUNT(*) AS n FROM tf_executions WHERE invocation_id=%s", (invocation_id,)
        )
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            """SELECT * FROM tf_executions WHERE invocation_id=%s
               ORDER BY started_at, id LIMIT %s OFFSET %s""",
            (invocation_id, limit, offset),
        )
        return Page(items=[_row_to_execution(row) for row in rows], total=total, offset=offset, limit=limit)

    async def requeue_expired_claims(
        self, *, now: datetime, lease_seconds: float
    ) -> list[ExecutionRecord]:
        async def txn(cursor: Any) -> list[ExecutionRecord]:
            await cursor.execute(
                """UPDATE tf_executions e SET status='lost', finished_at=(SELECT EXTRACT(EPOCH FROM now()))
                   WHERE e.status='running' AND e.lease_expires IS NOT NULL
                     AND e.lease_expires <= (SELECT EXTRACT(EPOCH FROM now()))
                   RETURNING e.*"""
            )
            rows = await cursor.fetchall()
            lost = [_row_to_execution(_describe(cursor, row)) for row in rows]
            for record in lost:
                await cursor.execute(
                    """UPDATE tf_invocations SET status='queued', worker_id=NULL,
                       updated_at=(SELECT EXTRACT(EPOCH FROM now()))
                       WHERE id=%s AND status IN ('claimed','running')""",
                    (record.invocation_id,),
                )
            return lost

        return await self._transaction(txn)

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
        async def txn(cursor: Any) -> None:
            await cursor.execute("SELECT revision FROM tf_schedules WHERE id=%s", (record.id,))
            existing = await cursor.fetchone()
            if existing is not None and record.revision == int(existing["revision"]):
                # Mutation without an explicit revision bump: bump for the caller.
                record.revision = int(existing["revision"]) + 1
            row = _schedule_to_row(record, self._serializer)
            columns = list(row)
            placeholders = ", ".join(["%s"] * len(columns))
            assigns = ", ".join(f"{c}=EXCLUDED.{c}" for c in columns if c != "id")
            await cursor.execute(
                f"""INSERT INTO tf_schedules ({', '.join(columns)}) VALUES ({placeholders})
                    ON CONFLICT (id) DO UPDATE SET {assigns}""",
                list(row.values()),
            )
            if invocation is not None:
                run = _invocation_to_row(invocation, self._serializer)
                marks = ", ".join(["%s"] * len(run))
                updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in run if c != "id")
                await cursor.execute(
                    f"""INSERT INTO tf_invocations ({', '.join(run)}) VALUES ({marks})
                        ON CONFLICT (id) DO UPDATE SET {updates}""",
                    list(run.values()),
                )

        await self._transaction(txn)

    async def compare_and_save_schedule(
        self, record: ScheduleRecord, *, expected_revision: int | None
    ) -> bool:
        row = _schedule_to_row(record, self._serializer)
        if expected_revision is None:
            marks = ", ".join(["%s"] * len(row))
            status_msg = await self._execute(
                f"""INSERT INTO tf_schedules ({', '.join(row)}) VALUES ({marks})
                    ON CONFLICT (id) DO NOTHING""",
                list(row.values()),
            )
            return _update_count(status_msg) > 0
        row["revision"] = expected_revision + 1
        columns = [c for c in row if c not in _SCHEDULE_CLAIM_COLUMNS]
        status_msg = await self._execute(
            f"""UPDATE tf_schedules SET {', '.join(f'{c}=%s' for c in columns)}
                WHERE id=%s AND revision=%s""",
            [*(row[c] for c in columns), record.id, expected_revision],
        )
        if _update_count(status_msg) == 0:
            return False
        record.revision = expected_revision + 1
        return True

    async def get_schedule(self, schedule_id: str) -> ScheduleRecord | None:
        row = await self._fetchone("SELECT * FROM tf_schedules WHERE id=%s", (schedule_id,))
        return _row_to_schedule(row, self._serializer) if row else None

    async def list_schedules(
        self, *, status: ScheduleStatus | None = None, limit: int = 100, offset: int = 0
    ) -> Page:
        params: list[Any] = []
        where = ""
        if status is not None:
            where = "WHERE status=%s"
            params.append(status.value)
        total_row = await self._fetchone(f"SELECT COUNT(*) AS n FROM tf_schedules {where}", params)
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            f"""SELECT * FROM tf_schedules {where}
                ORDER BY next_run_at NULLS LAST LIMIT %s OFFSET %s""",
            (*params, limit, offset),
        )
        return Page(
            items=[_row_to_schedule(row, self._serializer) for row in rows],
            total=total,
            offset=offset,
            limit=limit,
        )

    async def update_schedule_status(self, schedule_id: str, status: ScheduleStatus) -> bool:
        status_msg = await self._execute(
            """UPDATE tf_schedules SET status=%s,
               updated_at=(SELECT EXTRACT(EPOCH FROM now())), revision=revision+1 WHERE id=%s""",
            (status.value, schedule_id),
        )
        return _update_count(status_msg) > 0

    async def delete_schedule(self, schedule_id: str) -> bool:
        status_msg = await self._execute("DELETE FROM tf_schedules WHERE id=%s", (schedule_id,))
        return _update_count(status_msg) > 0

    async def claim_due_schedules(
        self, *, now: datetime, scheduler_id: str, lease_seconds: float, limit: int = 100
    ) -> list[ScheduleRecord]:
        async def txn(cursor: Any) -> list[ScheduleRecord]:
            await cursor.execute(
                """UPDATE tf_schedules s SET locked_by=%s,
                       lease_expires=(SELECT EXTRACT(EPOCH FROM now())) + %s
                   WHERE s.id IN (
                       SELECT id FROM tf_schedules
                       WHERE status='active' AND next_run_at IS NOT NULL
                         AND next_run_at <= (SELECT EXTRACT(EPOCH FROM now()))
                         AND (locked_by IS NULL OR lease_expires IS NULL
                              OR lease_expires <= (SELECT EXTRACT(EPOCH FROM now())))
                       ORDER BY next_run_at LIMIT %s
                       FOR UPDATE SKIP LOCKED)
                   RETURNING s.*""",
                (scheduler_id, lease_seconds, limit),
            )
            rows = await cursor.fetchall()
            claimed = []
            for row in rows:
                record = _row_to_schedule(_describe(cursor, row), self._serializer)
                record.locked_by = scheduler_id
                record.lease_expires_at = utcnow() + timedelta(seconds=lease_seconds)
                claimed.append(record)
            return claimed

        return await self._transaction(txn)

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
        async def txn(cursor: Any) -> bool:
            guard = ""
            params: list[Any] = [
                to_utc(next_run_at).timestamp(),
                run_count,
                to_utc(last_run_at).timestamp(),
                schedule_id,
                scheduler_id,
            ]
            if expected_revision is not None:
                guard = " AND revision=%s"
                params.append(expected_revision)
            await cursor.execute(
                f"""UPDATE tf_schedules SET locked_by=NULL, lease_expires=NULL, next_run_at=%s,
                   run_count=%s, last_run_at=%s, updated_at=(SELECT EXTRACT(EPOCH FROM now())),
                   revision=revision+1
                   WHERE id=%s AND locked_by=%s{guard}""",
                params,
            )
            updated = cursor.rowcount > 0
            if updated and status is not None:
                await cursor.execute(
                    "UPDATE tf_schedules SET status=%s WHERE id=%s", (status.value, schedule_id)
                )
            return updated

        return await self._transaction(txn)

    # -- workers -----------------------------------------------------------------
    async def register_worker(self, record: WorkerRecord) -> None:
        await self._execute(
            """INSERT INTO tf_workers
               (id, hostname, pid, status, concurrency, queues_json, version, started_at,
                last_heartbeat, capabilities_json)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
               ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status,
               last_heartbeat=EXCLUDED.last_heartbeat""",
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

    async def deregister_worker(self, worker_id: str) -> None:
        await self._execute(
            "UPDATE tf_workers SET status='stopped' WHERE id=%s", (worker_id,)
        )

    async def heartbeat_worker(
        self, worker_id: str, *, at: datetime, status: str | None = None
    ) -> bool:
        if status is not None:
            status_msg = await self._execute(
                "UPDATE tf_workers SET last_heartbeat=%s, status=%s WHERE id=%s",
                (to_utc(at).timestamp(), status, worker_id),
            )
        else:
            status_msg = await self._execute(
                "UPDATE tf_workers SET last_heartbeat=%s WHERE id=%s",
                (to_utc(at).timestamp(), worker_id),
            )
        return _update_count(status_msg) > 0

    async def list_workers(self, *, limit: int = 100, offset: int = 0) -> Page:
        total_row = await self._fetchone("SELECT COUNT(*) AS n FROM tf_workers")
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            "SELECT * FROM tf_workers ORDER BY started_at LIMIT %s OFFSET %s", (limit, offset)
        )
        return Page(items=[_row_to_worker(row) for row in rows], total=total, offset=offset, limit=limit)

    async def find_lost_workers(
        self, *, heartbeat_timeout: float, now: datetime
    ) -> list[WorkerRecord]:
        rows = await self._fetchall(
            """SELECT * FROM tf_workers
               WHERE status IN ('running','ready','starting')
                 AND (last_heartbeat IS NULL OR last_heartbeat < %s)""",
            (to_utc(now).timestamp() - heartbeat_timeout,),
        )
        lost = [_row_to_worker(row) for row in rows]
        for worker in lost:
            await self._execute(
                "UPDATE tf_workers SET status='lost' WHERE id=%s", (worker.id,)
            )
            worker.status = "lost"
        return lost

    # -- dead letters --------------------------------------------------------------
    async def save_dead_letter(self, record: DeadLetterRecord) -> None:
        await self._execute(_INSERT_DEAD_LETTER, _dead_letter_values(record))

    async def list_dead_letters(
        self, *, limit: int = 50, offset: int = 0, archived: bool | None = False
    ) -> Page:
        where = ""
        params: list[Any] = []
        if archived is not None:
            where = "WHERE archived=%s"
            params.append(archived)
        total_row = await self._fetchone(
            f"SELECT COUNT(*) AS n FROM tf_dead_letters {where}", params
        )
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            f"SELECT * FROM tf_dead_letters {where} ORDER BY created_at DESC LIMIT %s OFFSET %s",
            (*params, limit, offset),
        )
        return Page(items=[_row_to_dead_letter(row) for row in rows], total=total, offset=offset, limit=limit)

    async def get_dead_letter(self, dead_letter_id: str) -> DeadLetterRecord | None:
        row = await self._fetchone("SELECT * FROM tf_dead_letters WHERE id=%s", (dead_letter_id,))
        return _row_to_dead_letter(row) if row else None

    async def archive_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        status_msg = await self._execute(
            "UPDATE tf_dead_letters SET archived=TRUE, archived_at=%s WHERE id=%s",
            (to_utc(now).timestamp(), dead_letter_id),
        )
        return _update_count(status_msg) > 0

    async def discard_dead_letter(self, dead_letter_id: str) -> bool:
        status_msg = await self._execute("DELETE FROM tf_dead_letters WHERE id=%s", (dead_letter_id,))
        return _update_count(status_msg) > 0

    async def resolve_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        status_msg = await self._execute(
            "UPDATE tf_dead_letters SET resolved=TRUE, resolved_at=%s WHERE id=%s AND resolved=FALSE",
            (to_utc(now).timestamp(), dead_letter_id),
        )
        return _update_count(status_msg) > 0

    # -- audit log -----------------------------------------------------------------
    async def append_audit(self, record: AuditRecord) -> None:
        await self._execute(
            """INSERT INTO tf_audit_log (id, at, actor, action, target_type, target_id, details_json, tenant)
               VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s)""",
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
        clauses: list[str] = []
        params: list[Any] = []
        if action is not None:
            clauses.append("action=%s")
            params.append(action)
        if target_type is not None:
            clauses.append("target_type=%s")
            params.append(target_type)
        if target_id is not None:
            clauses.append("target_id=%s")
            params.append(target_id)
        if tenant is not None:
            clauses.append("tenant=%s")
            params.append(tenant)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        total_row = await self._fetchone(f"SELECT COUNT(*) AS n FROM tf_audit_log {where}", params)
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            f"SELECT * FROM tf_audit_log {where} ORDER BY at DESC, id LIMIT %s OFFSET %s",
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
                details=row["details_json"] if isinstance(row["details_json"], dict) else json.loads(row["details_json"] or "{}"),
                tenant=row["tenant"],
            )
            for row in rows
        ]
        return Page(items=items, total=total, offset=offset, limit=limit)

    # -- checkpoints ----------------------------------------------------------------
    async def save_checkpoint(self, record: CheckpointRecord) -> None:
        await self._execute(
            """INSERT INTO tf_checkpoints (invocation_id, task_name, version, payload_json, updated_at)
               VALUES (%s,%s,%s,%s,(SELECT EXTRACT(EPOCH FROM now())))
               ON CONFLICT (invocation_id) DO UPDATE SET task_name=EXCLUDED.task_name,
               version=EXCLUDED.version, payload_json=EXCLUDED.payload_json,
               updated_at=(SELECT EXTRACT(EPOCH FROM now()))""",
            (record.invocation_id, record.task_name, record.version, record.payload_json),
        )

    async def get_checkpoint(self, invocation_id: str) -> CheckpointRecord | None:
        row = await self._fetchone("SELECT * FROM tf_checkpoints WHERE invocation_id=%s", (invocation_id,))
        if not row:
            return None
        return CheckpointRecord(
            invocation_id=row["invocation_id"],
            task_name=row["task_name"],
            version=int(row["version"]),
            payload_json=row["payload_json"],
            updated_at=from_epoch(row["updated_at"]) if row["updated_at"] else None,
        )

    async def delete_checkpoint(self, invocation_id: str) -> bool:
        status_msg = await self._execute(
            "DELETE FROM tf_checkpoints WHERE invocation_id=%s", (invocation_id,)
        )
        return _update_count(status_msg) > 0

    # -- application events -----------------------------------------------------------
    async def append_event(self, record: EventRecord) -> None:
        await self._execute(
            """INSERT INTO tf_events
               (id, event_type, payload_json, attributes_json, occurred_at, source, tenant,
                version, correlation_id, dead_letter, delivery_error)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (id) DO NOTHING""",
            (
                record.id,
                record.event_type,
                record.payload_json,
                record.attributes_json,
                record.occurred_at.timestamp() if record.occurred_at else utcnow().timestamp(),
                record.source,
                record.tenant,
                record.version,
                record.correlation_id,
                record.dead_letter,
                record.delivery_error,
            ),
        )

    async def get_event(self, event_id: str) -> EventRecord | None:
        row = await self._fetchone("SELECT * FROM tf_events WHERE id=%s", (event_id,))
        return _row_to_event(row) if row else None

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
        clauses: list[str] = []
        params: list[Any] = []
        if event_type is not None:
            clauses.append("event_type=%s")
            params.append(event_type)
        if since is not None:
            clauses.append("occurred_at >= %s")
            params.append(to_utc(since).timestamp())
        if until is not None:
            clauses.append("occurred_at <= %s")
            params.append(to_utc(until).timestamp())
        if dead_letter is not None:
            clauses.append("dead_letter=%s")
            params.append(dead_letter)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        total_row = await self._fetchone(f"SELECT COUNT(*) AS n FROM tf_events {where}", params)
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            f"SELECT * FROM tf_events {where} ORDER BY occurred_at, id LIMIT %s OFFSET %s",
            (*params, limit, offset),
        )
        return Page(items=[_row_to_event(row) for row in rows], total=total, offset=offset, limit=limit)

    async def mark_event_consumed(self, consumer: str, event_id: str) -> bool:
        status_msg = await self._execute(
            """INSERT INTO tf_event_consumers (event_id, consumer) VALUES (%s,%s)
               ON CONFLICT (event_id, consumer) DO NOTHING""",
            (event_id, consumer),
        )
        return _update_count(status_msg) > 0

    async def list_event_consumers(self, event_id: str) -> list[str]:
        rows = await self._fetchall(
            "SELECT consumer FROM tf_event_consumers WHERE event_id=%s ORDER BY consumer",
            (event_id,),
        )
        return [row["consumer"] for row in rows]

    # -- workflows ---------------------------------------------------------------------
    async def save_workflow_state(
        self,
        workflow_id: str,
        document: dict[str, Any],
        *,
        expected_revision: int | None = None,
    ) -> bool:
        status = document.get("status", "running")
        if expected_revision is not None:
            payload = dump_workflow_document({**document, "revision": expected_revision + 1})
            row = await self._fetchone(
                """UPDATE tf_workflows SET document_json=%s::jsonb, status=%s,
                   updated_at=(SELECT EXTRACT(EPOCH FROM now()))
                   WHERE id=%s AND COALESCE((document_json->>'revision')::bigint, 0)=%s
                   RETURNING id""",
                (payload, status, workflow_id, expected_revision),
            )
            return row is not None
        await self._execute(
            """INSERT INTO tf_workflows (id, document_json, status, created_at, updated_at)
               VALUES (%s,%s::jsonb,%s,(SELECT EXTRACT(EPOCH FROM now())),(SELECT EXTRACT(EPOCH FROM now())))
               ON CONFLICT (id) DO UPDATE SET document_json=jsonb_set(
                   EXCLUDED.document_json, '{revision}',
                   to_jsonb(COALESCE((tf_workflows.document_json->>'revision')::bigint, 0) + 1)),
               status=EXCLUDED.status, updated_at=(SELECT EXTRACT(EPOCH FROM now()))""",
            (workflow_id, dump_workflow_document({**document, "revision": 1}), status),
        )
        return True

    async def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None:
        row = await self._fetchone(
            "SELECT document_json FROM tf_workflows WHERE id=%s", (workflow_id,)
        )
        return load_workflow_document(row["document_json"]) if row else None

    async def list_workflows(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> Page:
        params: list[Any] = []
        where = ""
        if status is not None:
            where = "WHERE status=%s"
            params.append(status)
        total_row = await self._fetchone(f"SELECT COUNT(*) AS n FROM tf_workflows {where}", params)
        total = int(total_row["n"]) if total_row else 0
        rows = await self._fetchall(
            f"SELECT document_json FROM tf_workflows {where} ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s",
            (*params, limit, offset),
        )
        return Page(items=[load_workflow_document(r["document_json"]) for r in rows], total=total, offset=offset, limit=limit)

    async def iter_workflows(
        self, statuses: Sequence[str], *, batch_size: int = 100
    ) -> AsyncIterator[list[dict[str, Any]]]:
        # One statement per batch, so a workflow that moves between the statuses
        # is seen under one of them; one index range per status.
        ranges = " UNION ALL ".join(
            """(SELECT id, document_json FROM tf_workflows
                WHERE status=%s AND id>%s ORDER BY id LIMIT %s)"""
            for _ in statuses
        )
        query = f"SELECT * FROM ({ranges}) AS batch ORDER BY id LIMIT %s"
        after = ""
        while True:
            params = [value for status in statuses for value in (status, after, batch_size)]
            rows = await self._fetchall(query, (*params, batch_size))
            if not rows:
                return
            after = rows[-1]["id"]
            yield [load_workflow_document(row["document_json"]) for row in rows]

    # -- outbox ----------------------------------------------------------------------
    async def consume_outbox(
        self,
        *,
        limit: int = 100,
        claimed_by: str | None = None,
        lease_seconds: float | None = None,
    ) -> list[OutboxRecord]:
        async def txn(cursor: Any) -> list[OutboxRecord]:
            await cursor.execute(
                """SELECT * FROM tf_outbox WHERE sent_at IS NULL
                   AND (claimed_by IS NULL OR lease_expires IS NULL
                        OR lease_expires <= (SELECT EXTRACT(EPOCH FROM now())))
                   ORDER BY created_at LIMIT %s FOR UPDATE SKIP LOCKED""",
                (limit,),
            )
            rows = await cursor.fetchall()
            if claimed_by is not None and lease_seconds is not None and rows:
                ids = [row["id"] for row in rows]
                await cursor.execute(
                    """UPDATE tf_outbox SET claimed_by=%s,
                       lease_expires=(SELECT EXTRACT(EPOCH FROM now())) + %s
                       WHERE id = ANY(%s)""",
                    (claimed_by, lease_seconds, ids),
                )
            return [_row_to_outbox(_describe(cursor, row)) for row in rows]

        return await self._transaction(txn)

    async def mark_outbox_sent(self, outbox_ids: list[str] | tuple[str, ...]) -> None:
        await self._execute(
            """UPDATE tf_outbox SET sent_at=(SELECT EXTRACT(EPOCH FROM now())),
               claimed_by=NULL, lease_expires=NULL
               WHERE id = ANY(%s)""",
            (list(outbox_ids),),
        )

    async def record_outbox_failure(self, outbox_ids: Sequence[str], error: str) -> None:
        await self._execute(
            """UPDATE tf_outbox SET attempts=attempts+1, last_error=%s,
               claimed_by=NULL, lease_expires=NULL
               WHERE id = ANY(%s)""",
            (error, list(outbox_ids)),
        )

    async def recover_expired_outbox(self, *, now: datetime) -> list[OutboxRecord]:
        rows = await self._fetchall(
            """SELECT * FROM tf_outbox WHERE sent_at IS NULL
               AND claimed_by IS NOT NULL AND lease_expires IS NOT NULL
               AND lease_expires <= %s""",
            (to_utc(now).timestamp(),),
        )
        if rows:
            await self._execute(
                """UPDATE tf_outbox SET claimed_by=NULL, lease_expires=NULL
                   WHERE id = ANY(%s)""",
                ([row["id"] for row in rows],),
            )
        return [_row_to_outbox(row) for row in rows]

    async def count_unsent_outbox(self) -> int:
        row = await self._fetchone("SELECT COUNT(*) AS n FROM tf_outbox WHERE sent_at IS NULL")
        return int(row["n"]) if row else 0

    # -- maintenance -----------------------------------------------------------------
    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        keys = await self._fetchall("SELECT key FROM tf_idempotency WHERE expires_at <= %s", (to_utc(now).timestamp(),))
        await self._execute("DELETE FROM tf_idempotency WHERE expires_at <= %s", (to_utc(now).timestamp(),))
        await self._execute(
            """DELETE FROM tf_outbox WHERE sent_at IS NOT NULL
               AND created_at < %s""",
            (to_utc(now).timestamp() - 3600,),
        )
        await self._execute(
            "DELETE FROM tf_results WHERE expires_at IS NOT NULL AND expires_at <= %s",
            (to_utc(now).timestamp(),),
        )
        return {"idempotency_keys": len(keys)}

    async def delete_finished_invocations(
        self, *, before: datetime, limit: int = 200, cursor: str | None = None
    ) -> tuple[list[str], str | None]:
        after = cursor or ""

        async def txn(db: Any) -> tuple[list[str], str | None]:
            await db.execute(
                "SELECT id FROM tf_invocations WHERE id > %s ORDER BY id LIMIT %s", (after, limit)
            )
            page = [_describe(db, row)["id"] for row in await db.fetchall()]
            if not page:
                return [], None
            following = page[-1] if len(page) == limit else None
            await db.execute(
                _SELECT_DELETABLE,
                (
                    after,
                    page[-1],
                    [state.value for state in FINISHED_STATES],
                    to_utc(before).timestamp(),
                ),
            )
            rows = [_describe(db, row) for row in await db.fetchall()]
            workflows = list({row["workflow_id"] for row in rows if row["workflow_id"]})
            if workflows:
                # Locked until the commit, so that no retry reopens them meanwhile.
                await db.execute(
                    """SELECT id FROM tf_workflows WHERE id = ANY(%s) AND status = ANY(%s)
                       FOR SHARE SKIP LOCKED""",
                    (workflows, list(FINISHED_WORKFLOWS)),
                )
                finished = {_describe(db, row)["id"] for row in await db.fetchall()}
                await db.execute("SELECT id FROM tf_workflows WHERE id = ANY(%s)", (workflows,))
                needed = {_describe(db, row)["id"] for row in await db.fetchall()} - finished
                rows = [row for row in rows if row["workflow_id"] not in needed]
            ids = [row["id"] for row in rows]
            if ids:
                for table, column in (
                    ("tf_executions", "invocation_id"),
                    ("tf_checkpoints", "invocation_id"),
                    ("tf_results", "invocation_id"),
                    ("tf_invocations", "id"),
                ):
                    await db.execute(f"DELETE FROM {table} WHERE {column} = ANY(%s)", (ids,))
            return ids, following

        return await self._transaction(txn)


# ====================================================================== #
# Results
# ====================================================================== #
class PostgresResultStore(_PGBase):
    """Durable result store on PostgreSQL."""

    def __init__(
        self,
        dsn: str = "postgresql://localhost:5432/taskflow",
        *,
        pool_size: int = 5,
        pool: Any | None = None,
    ) -> None:
        super().__init__(dsn, pool_size=pool_size, pool=pool)

    async def connect(self) -> None:
        pool = await self._connect_pool()
        await _PGSchema.ensure(pool)

    async def save_result(self, record: ResultRecord) -> None:
        await self._execute(
            """INSERT INTO tf_results (invocation_id, payload, format, result_type, created_at, expires_at)
               VALUES (%s,%s,%s,%s,%s,%s)
               ON CONFLICT (invocation_id) DO UPDATE SET payload=EXCLUDED.payload,
               format=EXCLUDED.format, result_type=EXCLUDED.result_type,
               created_at=EXCLUDED.created_at, expires_at=EXCLUDED.expires_at""",
            (
                record.invocation_id,
                psycopg_binary(record.payload),
                record.format,
                record.result_type,
                (record.created_at or utcnow()).timestamp(),
                record.expires_at.timestamp() if record.expires_at else None,
            ),
        )

    async def get_result(self, invocation_id: str) -> ResultRecord | None:
        row = await self._fetchone("SELECT * FROM tf_results WHERE invocation_id=%s", (invocation_id,))
        if row is None:
            return None
        return ResultRecord(
            invocation_id=row["invocation_id"],
            payload=bytes(row["payload"]),
            format=row["format"],
            result_type=row["result_type"],
            created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
            expires_at=from_epoch(row["expires_at"]) if row["expires_at"] else None,
        )

    async def delete_result(self, invocation_id: str) -> None:
        await self._execute("DELETE FROM tf_results WHERE invocation_id=%s", (invocation_id,))

    async def delete_results(self, invocation_ids: Sequence[str]) -> None:
        await self._execute(
            "DELETE FROM tf_results WHERE invocation_id = ANY(%s)", (list(invocation_ids),)
        )

    async def purge_expired(self, now: datetime) -> int:
        status = await self._execute(
            "DELETE FROM tf_results WHERE expires_at IS NOT NULL AND expires_at <= %s",
            (to_utc(now).timestamp(),),
        )
        return _update_count(status)

    async def health(self) -> dict[str, Any]:
        try:
            row = await self._fetchone("SELECT 1 AS ok")
            return {"healthy": bool(row), "backend": "postgres"}
        except Exception as exc:
            return {"healthy": False, "backend": "postgres", "error": str(exc)}


# ====================================================================== #
# Coordination
# ====================================================================== #
class PostgresCoordination(_PGBase):
    """Atomic coordination primitives on PostgreSQL (transactions)."""

    def capabilities(self) -> dict[str, Any]:
        return {"distributed": True}

    async def connect(self) -> None:
        pool = await self._connect_pool()
        await _PGSchema.ensure(pool)

    async def now(self) -> datetime:
        row = await self._fetchone("SELECT EXTRACT(EPOCH FROM now()) AS ts")
        return from_epoch(float(row["ts"])) if row else utcnow()

    async def health(self) -> dict[str, Any]:
        try:
            row = await self._fetchone("SELECT 1 AS ok")
            return {"healthy": bool(row), "backend": "postgres", "distributed": True}
        except Exception as exc:
            return {"healthy": False, "backend": "postgres", "error": str(exc)}

    async def acquire_lock(
        self, key: str, *, owner: str, ttl: float, now: datetime
    ) -> Any | None:
        async def txn(cursor: Any) -> Any | None:
            now_ts = to_utc(now).timestamp()
            expires = now_ts + ttl
            # One statement, so that a key without a row yet has one winner too.
            await cursor.execute(
                """INSERT INTO tf_locks AS held (key, owner, fence, expires) VALUES (%s,%s,1,%s)
                   ON CONFLICT (key) DO UPDATE SET owner=EXCLUDED.owner,
                   fence=held.fence + 1, expires=EXCLUDED.expires
                   WHERE held.owner IS NULL OR held.expires IS NULL OR held.expires <= %s
                   RETURNING fence""",
                (key, owner, expires, now_ts),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            new_fence = int(_describe(cursor, row)["fence"])
            from taskflow.backends.base import FenceToken

            return FenceToken(key=key, owner=owner, fence=new_fence, expires_at=from_epoch(expires))

        return await self._transaction(txn)

    async def release_lock(self, key: str, *, owner: str, fence: int) -> bool:
        async def txn(cursor: Any) -> bool:
            # Keep the row so the fence counter stays monotonic.
            await cursor.execute(
                "UPDATE tf_locks SET owner=NULL, expires=NULL WHERE key=%s AND owner=%s AND fence=%s",
                (key, owner, fence),
            )
            return cursor.rowcount > 0

        return await self._transaction(txn)

    async def renew_lock(
        self, key: str, *, owner: str, fence: int, ttl: float, now: datetime
    ) -> datetime | None:
        async def txn(cursor: Any) -> datetime | None:
            await cursor.execute(
                """UPDATE tf_locks SET expires=%s
                   WHERE key=%s AND owner=%s AND fence=%s AND expires > %s
                   RETURNING expires""",
                (to_utc(now).timestamp() + ttl, key, owner, fence, to_utc(now).timestamp()),
            )
            row = await cursor.fetchone()
            return from_epoch(float(_describe(cursor, row)["expires"])) if row else None

        return await self._transaction(txn)

    async def incr_window_counter(
        self, key: str, *, window: float, now: datetime, amount: int = 1
    ) -> int:
        now_ts = to_utc(now).timestamp()
        bucket = str(int(now_ts // window))
        expires = (int(now_ts // window) + 1) * window
        async def txn(cursor: Any) -> int:
            await cursor.execute(
                """INSERT INTO tf_counters (name, bucket, value, expires) VALUES (%s,%s,%s,%s)
                   ON CONFLICT (name, bucket) DO UPDATE SET value = tf_counters.value + %s
                   RETURNING value""",
                (key, bucket, amount, expires, amount),
            )
            row = await cursor.fetchone()
            await cursor.execute("DELETE FROM tf_counters WHERE expires <= %s", (now_ts,))
            return int(_describe(cursor, row)["value"])

        return await self._transaction(txn)

    async def record_and_count(
        self, key: str, *, window: float, now: datetime, limit_hint: int = 0
    ) -> int:
        now_ts = to_utc(now).timestamp()
        async def txn(cursor: Any) -> int:
            # Concurrent callers do not see each other's uncommitted events.
            await cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"tf_rate_events:{key}",)
            )
            await cursor.execute(
                "DELETE FROM tf_rate_events WHERE name=%s AND ts <= %s", (key, now_ts - window)
            )
            await cursor.execute(
                "SELECT COUNT(*) AS n FROM tf_rate_events WHERE name=%s AND ts > %s",
                (key, now_ts - window),
            )
            row = await cursor.fetchone()
            count = int(_describe(cursor, row)["n"]) + 1
            if not 0 < limit_hint < count:
                await cursor.execute(
                    "INSERT INTO tf_rate_events (name, ts, expires) VALUES (%s,%s,%s)",
                    (key, now_ts, now_ts + window),
                )
            return count

        return await self._transaction(txn)

    async def token_bucket_take(
        self, key: str, *, capacity: int, refill_rate: float, now: datetime, cost: int = 1
    ) -> tuple[bool, float]:
        now_ts = to_utc(now).timestamp()
        async def txn(cursor: Any) -> tuple[bool, float]:
            # Locks a bucket that has no row yet, too.
            await cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"tf_token_buckets:{key}",)
            )
            await cursor.execute("SELECT tokens, last_ts FROM tf_token_buckets WHERE key=%s FOR UPDATE", (key,))
            row = await cursor.fetchone()
            if row is not None:
                data = _describe(cursor, row)
                tokens, last = float(data["tokens"]), float(data["last_ts"])
            else:
                tokens, last = float(capacity), now_ts
            tokens = min(float(capacity), tokens + (now_ts - last) * refill_rate)
            if tokens >= cost:
                tokens -= cost
                allowed, wait = True, 0.0
            else:
                needed = cost - tokens
                allowed = False
                wait = needed / refill_rate if refill_rate > 0 else float("inf")
            await cursor.execute(
                """INSERT INTO tf_token_buckets (key, tokens, last_ts) VALUES (%s,%s,%s)
                   ON CONFLICT (key) DO UPDATE SET tokens=EXCLUDED.tokens, last_ts=EXCLUDED.last_ts""",
                (key, tokens, now_ts),
            )
            return allowed, wait

        return await self._transaction(txn)

    async def lease_set_add(self, key: str, member: str, *, ttl: float, now: datetime) -> bool:
        now_ts = to_utc(now).timestamp()
        async def txn(cursor: Any) -> bool:
            await cursor.execute("DELETE FROM tf_lease_sets WHERE expires <= %s", (now_ts,))
            await cursor.execute(
                """INSERT INTO tf_lease_sets (key, member, expires) VALUES (%s,%s,%s)
                   ON CONFLICT (key, member) DO NOTHING""",
                (key, member, now_ts + ttl),
            )
            return cursor.rowcount > 0

        return await self._transaction(txn)

    async def lease_set_remove(self, key: str, member: str) -> bool:
        status = await self._execute(
            "DELETE FROM tf_lease_sets WHERE key=%s AND member=%s", (key, member)
        )
        return _update_count(status) > 0

    async def lease_set_try_add(
        self, key: str, member: str, *, limit: int, ttl: float, now: datetime
    ) -> bool:
        now_ts = to_utc(now).timestamp()

        async def txn(cursor: Any) -> bool:
            # Concurrent callers do not see each other's uncommitted members.
            await cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"tf_lease_sets:{key}",)
            )
            await cursor.execute(
                "DELETE FROM tf_lease_sets WHERE key=%s AND expires <= %s", (key, now_ts)
            )
            await cursor.execute(
                """INSERT INTO tf_lease_sets (key, member, expires)
                   SELECT %s, %s, %s
                   WHERE (SELECT COUNT(*) FROM tf_lease_sets WHERE key=%s) < %s
                   ON CONFLICT (key, member) DO NOTHING""",
                (key, member, now_ts + ttl, key, limit),
            )
            return bool(cursor.rowcount > 0)

        return bool(await self._transaction(txn))

    async def lease_set_renew(
        self, leases: Sequence[tuple[str, str]], *, ttl: float, now: datetime
    ) -> None:
        # Locked in one order, so that two workers renewing together cannot deadlock.
        await self._execute(
            """WITH held AS (
                   SELECT s.key, s.member FROM tf_lease_sets s
                   JOIN unnest(%s::text[], %s::text[]) AS l(key, member)
                     ON s.key = l.key AND s.member = l.member
                   ORDER BY s.key, s.member FOR UPDATE OF s
               )
               UPDATE tf_lease_sets SET expires = %s
               WHERE (key, member) IN (SELECT key, member FROM held)""",
            (
                [key for key, _ in leases],
                [member for _, member in leases],
                to_utc(now).timestamp() + ttl,
            ),
        )

    async def lease_set_count(self, key: str, *, now: datetime) -> int:
        row = await self._fetchone(
            """SELECT COUNT(*) AS n FROM tf_lease_sets WHERE key=%s AND expires > %s""",
            (key, to_utc(now).timestamp()),
        )
        return int(row["n"]) if row else 0

    async def lease_set_has(self, key: str, member: str, *, now: datetime) -> bool:
        row = await self._fetchone(
            "SELECT 1 AS ok FROM tf_lease_sets WHERE key=%s AND member=%s AND expires > %s",
            (key, member, to_utc(now).timestamp()),
        )
        return row is not None

    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        await self._execute("DELETE FROM tf_lease_sets WHERE expires <= %s", (to_utc(now).timestamp(),))
        await self._execute("DELETE FROM tf_counters WHERE expires <= %s", (to_utc(now).timestamp(),))
        await self._execute(
            # Rows without an expiry come from older versions; keep the former rule.
            """DELETE FROM tf_rate_events
               WHERE expires <= %s OR (expires IS NULL AND ts <= %s)""",
            (to_utc(now).timestamp(), to_utc(now).timestamp() - 3600),
        )
        return {"cleaned": 3}


# ====================================================================== #
# Helpers
# ====================================================================== #
def psycopg_binary(payload: bytes) -> Any:
    """Wrap bytes for psycopg BYTEA (psycopg accepts memoryview/bytes)."""
    return memoryview(payload)


def _describe(cursor: Any, row: Any) -> dict[str, Any]:
    if row is None:
        return {}
    if isinstance(row, dict):
        return row
    return {desc.name: row[index] for index, desc in enumerate(cursor.description)}


def _update_count(status_message: str) -> int:
    """Parse the trailing count from a psycopg status like ``UPDATE 3``."""
    if not status_message:
        return 0
    parts = status_message.split()
    try:
        return int(parts[-1])
    except (ValueError, IndexError):
        return 0


def _row_to_message(row: dict[str, Any]) -> TaskMessage:
    return TaskMessage(
        id=row["id"],
        invocation_id=row["invocation_id"],
        task_name=row["task_name"],
        queue=row["queue"],
        priority=int(row["priority"]),
        attempt=int(row["attempt"]),
        payload=bytes(row["payload"]),
        format=row["format"],
        headers=row["headers"] if isinstance(row["headers"], dict) else json.loads(row["headers"]),
        ready_at=from_epoch(row["ready_at"]) if row["ready_at"] else None,
        created_at=from_epoch(row["created_at"]) if row["created_at"] else None,
        delivery_count=int(row.get("delivery_count") or 0),
    )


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


def _row_to_invocation(row: dict[str, Any], serializer: JSONSerializer) -> TaskInvocation:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    return TaskInvocation(
        id=row["id"],
        task_name=row["task_name"],
        args=tuple(serializer.deserialize_arguments(row["args_json"], list)),
        kwargs=serializer.deserialize_arguments(row["kwargs_json"], dict),
        queue=row["queue"],
        priority=int(row["priority"]),
        status=TaskState(row["status"]),
        created_at=_ts("created_at"),
        scheduled_at=_ts("scheduled_at"),
        started_at=_ts("started_at"),
        finished_at=_ts("finished_at"),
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
        schedule_id=row.get("schedule_id"),
        scheduled_fire_time=_ts("scheduled_fire_time"),
        next_retry_at=_ts("next_retry_at"),
        last_error=row["last_error"],
        result_id=row["result_id"],
        updated_at=_ts("updated_at"),
    )


def _row_to_execution(row: dict[str, Any]) -> ExecutionRecord:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    return ExecutionRecord(
        id=row["id"],
        invocation_id=row["invocation_id"],
        attempt=int(row["attempt"]),
        status=ExecutionStatus(row["status"]),
        worker_id=row["worker_id"],
        started_at=_ts("started_at"),
        finished_at=_ts("finished_at"),
        duration=row["duration"],
        result_ref=row["result_ref"],
        error=row["error"],
        exc_type=row["exc_type"],
        traceback=row["traceback"],
        fence=int(row["fence"]),
        lease_expires_at=_ts("lease_expires"),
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


def _row_to_schedule(row: dict[str, Any], serializer: JSONSerializer) -> ScheduleRecord:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    trigger = row["trigger_json"]
    options = row["options_json"]
    return ScheduleRecord(
        id=row["id"],
        task_name=row["task_name"],
        args=tuple(serializer.deserialize_arguments(row["args_json"], list)),
        kwargs=serializer.deserialize_arguments(row["kwargs_json"], dict),
        trigger=trigger if isinstance(trigger, dict) else json.loads(trigger),
        timezone=row["timezone"],
        status=ScheduleStatus(row["status"]),
        misfire_policy=row["misfire_policy"],
        queue=row["queue"],
        priority=int(row["priority"]),
        max_runs=row["max_runs"],
        start_at=_ts("start_at"),
        end_at=_ts("end_at"),
        next_run_at=_ts("next_run_at"),
        last_run_at=_ts("last_run_at"),
        run_count=int(row["run_count"]),
        locked_by=row["locked_by"],
        lease_expires_at=_ts("lease_expires"),
        created_at=_ts("created_at"),
        updated_at=_ts("updated_at"),
        correlation_id=row["correlation_id"],
        tags=tuple(json.loads(row["tags_json"] or "[]")),
        description=row["description"],
        options=options if isinstance(options, dict) else json.loads(options or "{}"),
        revision=int(row.get("revision") or 0),
        overlap_policy=row.get("overlap_policy") or "allow",
        tenant=row.get("tenant"),
    )


def _row_to_worker(row: dict[str, Any]) -> WorkerRecord:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    capabilities = row.get("capabilities_json", {})
    return WorkerRecord(
        id=row["id"],
        hostname=row["hostname"],
        pid=int(row["pid"]),
        status=row["status"],
        concurrency=int(row["concurrency"]),
        queues=tuple(json.loads(row["queues_json"] or "[]")),
        version=row.get("version") or "",
        started_at=_ts("started_at"),
        last_heartbeat=_ts("last_heartbeat"),
        capabilities=capabilities if isinstance(capabilities, dict) else json.loads(capabilities),
    )


_INSERT_DEAD_LETTER = """INSERT INTO tf_dead_letters
    (id, invocation_id, task_name, queue, error, exc_type, attempts, created_at,
    resolved, resolved_at, classification, args_json, kwargs_json, archived,
    archived_at, tenant)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON CONFLICT (id) DO NOTHING"""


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
        record.resolved,
        record.resolved_at.timestamp() if record.resolved_at else None,
        record.classification,
        record.args_json,
        record.kwargs_json,
        record.archived,
        record.archived_at.timestamp() if record.archived_at else None,
        record.tenant,
    )


_INSERT_OUTBOX = """INSERT INTO tf_outbox (id, invocation_id, message_json, created_at, sent_at)
    VALUES (%s,%s,%s,%s,NULL)
    ON CONFLICT (id) DO NOTHING"""


def _outbox_values(message: TaskMessage) -> tuple[Any, ...]:
    from taskflow.dispatcher.dispatcher import message_to_json

    return (new_id("out"), message.invocation_id, message_to_json(message), utcnow().timestamp())


def _row_to_dead_letter(row: dict[str, Any]) -> DeadLetterRecord:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    return DeadLetterRecord(
        id=row["id"],
        invocation_id=row["invocation_id"],
        task_name=row["task_name"],
        queue=row["queue"],
        error=row["error"],
        exc_type=row["exc_type"],
        attempts=int(row["attempts"]),
        created_at=_ts("created_at"),
        resolved=bool(row["resolved"]),
        resolved_at=_ts("resolved_at"),
        classification=row.get("classification") or "exhausted",
        args_json=row.get("args_json"),
        kwargs_json=row.get("kwargs_json"),
        archived=bool(row.get("archived")),
        archived_at=_ts("archived_at"),
        tenant=row.get("tenant"),
    )


async def _insert_execution(cursor: Any, record: ExecutionRecord) -> None:
    """Store *record*, ending earlier claims, inside the caller's transaction."""
    await cursor.execute(
        """UPDATE tf_executions
           SET status='lost', finished_at=(SELECT EXTRACT(EPOCH FROM now()))
           WHERE invocation_id=%s AND status='running' AND id<>%s""",
        (record.invocation_id, record.id),
    )
    await cursor.execute(
        """INSERT INTO tf_executions
           (id, invocation_id, attempt, status, worker_id, started_at, finished_at, duration,
            result_ref, error, exc_type, traceback, fence, lease_expires)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (id) DO NOTHING""",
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


def _row_to_outbox(row: dict[str, Any]) -> OutboxRecord:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    return OutboxRecord(
        id=row["id"],
        invocation_id=row["invocation_id"],
        message_json=row["message_json"],
        created_at=_ts("created_at"),
        sent_at=_ts("sent_at"),
        claimed_by=row.get("claimed_by"),
        lease_expires_at=_ts("lease_expires"),
        attempts=int(row.get("attempts") or 0),
        last_error=row.get("last_error"),
    )


def _row_to_event(row: dict[str, Any]) -> EventRecord:
    def _ts(key: str) -> datetime | None:
        value = row.get(key)
        return from_epoch(float(value)) if value is not None else None

    return EventRecord(
        id=row["id"],
        event_type=row["event_type"],
        payload_json=row["payload_json"],
        attributes_json=row["attributes_json"],
        occurred_at=_ts("occurred_at"),
        source=row.get("source") or "application",
        tenant=row.get("tenant"),
        version=int(row.get("version") or 1),
        correlation_id=row.get("correlation_id"),
        dead_letter=bool(row.get("dead_letter")),
        delivery_error=row.get("delivery_error"),
    )


def _write_invocation_with_outbox(columns: list[str], placeholders: str, assigns: str, values: list[Any]) -> Any:
    async def txn(cursor: Any) -> None:
        invocation_values = values[: len(columns)]
        outbox_values = values[len(columns) :]
        await cursor.execute(
            f"""INSERT INTO tf_invocations ({', '.join(columns)}) VALUES ({placeholders})
                ON CONFLICT (id) DO UPDATE SET {assigns}""",
            invocation_values,
        )
        await cursor.execute(_INSERT_OUTBOX, outbox_values)

    return txn


_ = datetime
