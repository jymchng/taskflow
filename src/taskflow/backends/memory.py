"""In-memory backend: queues, persistence, results and coordination.

Purpose (PRD 18.1): local development, unit testing, lightweight
demonstrations. Everything lives in the current process and **is lost when
the process exits**. Despite being memory-only, the implementation is
complete: atomic claims, leases, delayed delivery, priorities, paused
queues, capacity limits (backpressure), idempotency, outbox, dead letters,
locks, counters and lease sets.

Thread-safety model: all operations run on the event loop and are guarded by
one ``asyncio.Lock`` per component, giving straight-line atomicity for the
critical claim/ack/transition operations.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import heapq
import itertools
from collections import OrderedDict
from collections.abc import AsyncIterator, Sequence
from datetime import datetime, timedelta
from typing import Any

from taskflow._utils import new_id, new_token, to_utc, utcnow
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import ClaimedMessage, LeaseInfo, QueueStats, TaskMessage
from taskflow.core.states import ExecutionStatus, ScheduleStatus, TaskState
from taskflow.exceptions import MessageNotFoundError, QueueFullError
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
    WorkflowRecord,
)
from taskflow.persistence.protocols import (
    FINISHED_STATES,
    FINISHED_WORKFLOWS,
    InvocationFilter,
    Page,
    PersistenceCapabilities,
)
from taskflow.queue.capabilities import QueueCapabilities
from taskflow.results.protocols import ResultRecord

__all__ = [
    "MemoryCoordination",
    "MemoryPersistence",
    "MemoryQueue",
    "MemoryResultStore",
]

_DEFAULT_LEASE = 300.0


# ====================================================================== #
# Queue
# ====================================================================== #
class _QueueState:
    __slots__ = ("capacity", "delayed", "in_flight", "paused", "ready", "seq")

    def __init__(self, capacity: int | None) -> None:
        self.ready: list[tuple[int, int, TaskMessage]] = []  # heap: (-priority, seq, msg)
        self.delayed: list[tuple[float, int, TaskMessage]] = []  # heap: (ready_ts, seq, msg)
        self.in_flight: dict[str, tuple[TaskMessage, LeaseInfo]] = {}
        self.seq = itertools.count()
        self.capacity = capacity
        self.paused = False


class MemoryQueue:
    """Process-local queue backend with the full feature set except durability."""

    def __init__(
        self,
        *,
        default_lease_seconds: float = _DEFAULT_LEASE,
        capacities: dict[str, int] | None = None,
    ) -> None:
        self._default_lease = default_lease_seconds
        self._queues: dict[str, _QueueState] = {}
        self._capacities = dict(capacities or {})
        self._lock = asyncio.Lock()
        self._cond: asyncio.Condition | None = None  # created lazily on the loop
        self._waiters = 0  # consumers currently blocked on ``_cond``

    # -- helpers ----------------------------------------------------------
    def _state(self, queue: str) -> _QueueState:
        state = self._queues.get(queue)
        if state is None:
            state = _QueueState(self._capacities.get(queue))
            self._queues[queue] = state
        return state

    def _cond_or_create(self) -> asyncio.Condition:
        if self._cond is None:
            self._cond = asyncio.Condition()
        return self._cond

    def _depth(self, state: _QueueState) -> int:
        return len(state.ready) + len(state.delayed) + len(state.in_flight)

    def _push_ready(self, state: _QueueState, message: TaskMessage) -> None:
        seq = next(state.seq)
        heapq.heappush(state.ready, (-message.priority, seq, message))

    async def _notify(self) -> None:
        # Nothing is waiting: taking the condition lock just to call
        # ``notify_all`` on an empty waiter list is pure overhead, and
        # enqueue is the hottest path in the queue.
        if self._waiters == 0:
            return
        cond = self._cond_or_create()
        async with cond:
            cond.notify_all()

    # -- lifecycle ---------------------------------------------------------
    async def connect(self) -> None:
        self._cond_or_create()

    async def close(self) -> None:
        await self._notify()

    async def now(self) -> datetime:
        return utcnow()

    def capabilities(self) -> QueueCapabilities:
        return QueueCapabilities(
            delayed_delivery=True,
            priority=True,
            fifo=True,
            visibility_timeout=True,
            acknowledgement=True,
            nack_requeue=True,
            transactions=False,
            distributed=False,
            durable=False,
            at_least_once=True,
            at_most_once=False,
            queue_pause=True,
            purge=True,
            capacity_limits=True,
            fenced_claims=True,
        )

    # -- produce -----------------------------------------------------------
    async def enqueue(self, message: TaskMessage) -> None:
        state = self._state(message.queue)
        # The critical section below contains no ``await``, so on the event
        # loop it is already atomic. Only take the lock when another
        # coroutine holds it (a multi-step operation) to keep the original
        # ordering guarantees without paying for an uncontended acquire on
        # every enqueue.
        if self._lock.locked():
            async with self._lock:
                self._enqueue_now(state, message)
        else:
            self._enqueue_now(state, message)
        # ``_notify`` only matters when a consumer is blocked in ``dequeue``;
        # checking here keeps the common enqueue path free of an extra call.
        if self._waiters:
            await self._notify()

    def _enqueue_now(self, state: _QueueState, message: TaskMessage) -> None:
        if state.capacity is not None and self._depth(state) >= state.capacity:
            raise QueueFullError(
                f"queue {message.queue!r} is at capacity ({state.capacity}); message {message.id} rejected"
            )
        if message.created_at is None:
            message.created_at = utcnow()
        ready_at = message.ready_at
        if ready_at is not None:
            ready_at = to_utc(ready_at)
            if ready_at > utcnow():
                seq = next(state.seq)
                heapq.heappush(state.delayed, (ready_at.timestamp(), seq, message))
                return
            message.ready_at = None
        heapq.heappush(state.ready, (-message.priority, next(state.seq), message))

    # -- consume -----------------------------------------------------------
    async def dequeue(
        self,
        *,
        queues: list[str] | tuple[str, ...],
        timeout: float | None = None,
        lease_seconds: float = _DEFAULT_LEASE,
    ) -> ClaimedMessage | None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout if timeout is not None else None
        cond = self._cond_or_create()
        while True:
            claimed = await self._try_claim(queues, lease_seconds)
            if claimed is not None:
                return claimed
            remaining = None
            if deadline is not None:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return None
            wait_for = min(0.5, remaining) if remaining is not None else 0.5
            try:
                async with cond:
                    self._waiters += 1
                    try:
                        await asyncio.wait_for(cond.wait(), timeout=wait_for)
                    finally:
                        self._waiters -= 1
            except TimeoutError:
                pass

    async def _try_claim(
        self, queues: list[str] | tuple[str, ...], lease_seconds: float
    ) -> ClaimedMessage | None:
        async with self._lock:
            now: datetime | None = None
            for queue_name in queues:
                state = self._queues.get(queue_name)
                if state is None:
                    state = self._state(queue_name)
                if not state.ready and not state.delayed and not state.in_flight:
                    # Empty queue: nothing to recover, promote or claim, and
                    # ``utcnow`` can be skipped entirely.
                    continue
                if now is None:
                    now = utcnow()
                self._recover_expired_locked(state, now)
                if state.paused:
                    continue
                self._promote_delayed_locked(state, now)
                while state.ready:
                    _, _, message = heapq.heappop(state.ready)
                    lease = LeaseInfo(
                        token=new_token(),
                        expires_at=now + timedelta(seconds=lease_seconds),
                        owner_id="",
                        fence=next(state.seq),
                    )
                    state.in_flight[message.id] = (message, lease)
                    message.delivery_count += 1
                    return ClaimedMessage(message=message, lease=lease)
        return None

    def _promote_delayed_locked(self, state: _QueueState, now: datetime) -> None:
        now_ts = now.timestamp()
        while state.delayed and state.delayed[0][0] <= now_ts:
            _, _, message = heapq.heappop(state.delayed)
            message.ready_at = None
            self._push_ready(state, message)

    def _recover_expired_locked(self, state: _QueueState, now: datetime) -> int:
        expired = [
            (mid, pair) for mid, pair in state.in_flight.items() if now >= pair[1].expires_at
        ]
        for message_id, (message, _lease) in expired:
            del state.in_flight[message_id]
            self._push_ready(state, message)
        return len(expired)

    # -- lease management ----------------------------------------------------
    async def renew_lease(self, claimed: ClaimedMessage, *, lease_seconds: float) -> datetime:
        state = self._state(claimed.message.queue)
        async with self._lock:
            pair = state.in_flight.get(claimed.message.id)
            if pair is None or pair[1].token != claimed.lease.token:
                raise MessageNotFoundError(f"message {claimed.message.id} lease lost")
            new_expiry = utcnow() + timedelta(seconds=lease_seconds)
            # The stored lease object is the authoritative one; update it in
            # place instead of rebuilding a LeaseInfo and a new tuple.
            pair[1].expires_at = new_expiry
            return new_expiry

    async def acknowledge(
        self, message_id: str, *, queue: str, claim: ClaimedMessage | None = None
    ) -> None:
        state = self._state(queue)
        async with self._lock:
            pair = state.in_flight.get(message_id)
            if pair is None or (claim is not None and pair[1].token != claim.lease.token):
                raise MessageNotFoundError(
                    f"message {message_id} is not in flight on queue {queue!r} for this claim"
                )
            del state.in_flight[message_id]

    async def reject(
        self,
        message_id: str,
        *,
        queue: str,
        requeue: bool = False,
        delay: float | None = None,
        claim: ClaimedMessage | None = None,
    ) -> None:
        state = self._state(queue)
        async with self._lock:
            pair = state.in_flight.get(message_id)
            if pair is None or (claim is not None and pair[1].token != claim.lease.token):
                raise MessageNotFoundError(
                    f"message {message_id} is not in flight on queue {queue!r} for this claim"
                )
            del state.in_flight[message_id]
            if requeue:
                message = pair[0]
                if delay:
                    message.ready_at = utcnow() + timedelta(seconds=delay)
                    seq = next(state.seq)
                    heapq.heappush(
                        state.delayed, (to_utc(message.ready_at).timestamp(), seq, message)
                    )
                else:
                    self._push_ready(state, message)
        await self._notify()

    async def recover_expired(self) -> int:
        now = utcnow()
        recovered = 0
        async with self._lock:
            for state in self._queues.values():
                recovered += self._recover_expired_locked(state, now)
        if recovered:
            await self._notify()
        return recovered

    # -- management -----------------------------------------------------------
    async def purge(self, queue: str) -> int:
        state = self._state(queue)
        async with self._lock:
            count = self._depth(state)
            state.ready.clear()
            state.delayed.clear()
            state.in_flight.clear()
        return count

    async def pause(self, queue: str) -> None:
        self._state(queue).paused = True

    async def resume(self, queue: str) -> None:
        self._state(queue).paused = False

    async def stats(self, queue: str) -> QueueStats:
        state = self._state(queue)
        async with self._lock:
            return QueueStats(
                name=queue,
                ready=len(state.ready),
                delayed=len(state.delayed),
                in_flight=len(state.in_flight),
                paused=state.paused,
                capacity=state.capacity,
            )

    async def depths(self, queues: list[str] | tuple[str, ...]) -> dict[str, int]:
        async with self._lock:
            return {q: self._depth(self._state(q)) for q in queues}

    async def health(self) -> dict[str, Any]:
        return {"healthy": True, "backend": "memory"}


# ====================================================================== #
# Persistence
# ====================================================================== #
def _workflow_document(record: WorkflowRecord) -> dict[str, Any]:
    """The backend-neutral document form of a stored workflow.

    A copy: callers edit documents before their save is decided.
    """
    return copy.deepcopy(
        {
            "id": record.id,
            "definition": record.definition,
            "state": record.state,
            "status": record.status,
            "revision": record.revision,
        }
    )


class MemoryPersistence:
    """Dict-backed persistence implementing the full persistence protocol."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._invocations: OrderedDict[str, TaskInvocation] = OrderedDict()
        self._executions: dict[str, ExecutionRecord] = {}
        self._executions_by_invocation: dict[str, list[str]] = {}
        self._schedules: dict[str, ScheduleRecord] = {}
        self._workers: dict[str, WorkerRecord] = {}
        self._dead_letters: dict[str, DeadLetterRecord] = {}
        self._idempotency: dict[str, tuple[str, datetime]] = {}
        self._workflows: dict[str, WorkflowRecord] = {}
        self._outbox: OrderedDict[str, OutboxRecord] = OrderedDict()
        self._audit: list[AuditRecord] = []
        self._checkpoints: dict[str, CheckpointRecord] = {}
        self._events: dict[str, EventRecord] = {}
        self._event_consumers: dict[str, set[str]] = {}

    # -- lifecycle ---------------------------------------------------------
    async def connect(self) -> None: ...
    async def close(self) -> None: ...
    async def now(self) -> datetime:
        return utcnow()

    def capabilities(self) -> PersistenceCapabilities:
        return PersistenceCapabilities(
            transactions=False,
            atomic_claim=True,
            outbox=True,
            migrations=False,
            durable=False,
            distributed=False,
            json_queries=False,
            dead_letter=True,
            idempotency=True,
            fenced_transitions=True,
            transition_effects=True,
            retention=True,
        )

    # Test/introspection helper: raw schedule record (same object the engine mutates).
    def _peek_schedule(self, schedule_id: str) -> ScheduleRecord | None:
        return self._schedules.get(schedule_id)

    async def health(self) -> dict[str, Any]:
        return {"healthy": True, "backend": "memory"}

    # -- invocations -------------------------------------------------------
    async def save_invocation(
        self, invocation: TaskInvocation, *, dispatch: TaskMessage | None = None
    ) -> None:
        async with self._lock:
            self._invocations[invocation.id] = invocation
            if dispatch is not None:
                self._add_to_outbox(dispatch)

    def _add_to_outbox(self, message: TaskMessage) -> None:
        import json as _json

        payload = _json.dumps(_message_to_dict(message), separators=(",", ":"), default=str)
        record = OutboxRecord(
            id=new_id("out"),
            invocation_id=message.invocation_id,
            message_json=payload,
            created_at=utcnow(),
        )
        self._outbox[record.id] = record

    async def get_invocation(self, invocation_id: str) -> TaskInvocation | None:
        async with self._lock:
            return self._invocations.get(invocation_id)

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
        async with self._lock:
            invocation = self._invocations.get(invocation_id)
            if invocation is None or invocation.status not in expected_from:
                return None
            if owner is not None:
                execution = self._executions.get(owner.execution_id)
                if (
                    execution is None
                    or execution.fence != owner.fence
                    or execution.status is not ExecutionStatus.RUNNING
                ):
                    return None
            updates: dict[str, Any] = {"status": to_status, "updated_at": utcnow()}
            if worker_id is not None:
                updates["worker_id"] = worker_id
            if started_at is not None:
                updates["started_at"] = started_at
            if finished_at is not None:
                updates["finished_at"] = finished_at
            if attempts is not None:
                updates["attempts"] = attempts
            if next_retry_at is not None:
                updates["next_retry_at"] = next_retry_at
            if last_error is not None:
                updates["last_error"] = last_error
            if result_id is not None:
                updates["result_id"] = result_id
            if headers is not None:
                updates["headers"] = dict(headers)
            if scheduled_at is not None:
                updates["scheduled_at"] = scheduled_at
            updated = invocation.copy_with(**updates)
            self._invocations[invocation_id] = updated
            if dispatch is not None:
                self._add_to_outbox(dispatch)
            if dead_letter is not None:
                self._dead_letters[dead_letter.id] = dead_letter
            return updated

    async def update_invocation_fields(self, invocation_id: str, fields: dict[str, Any]) -> None:
        async with self._lock:
            invocation = self._invocations.get(invocation_id)
            if invocation is not None:
                self._invocations[invocation_id] = invocation.copy_with(
                    **fields, updated_at=utcnow()
                )

    async def list_invocations(
        self, filter: InvocationFilter, *, limit: int = 50, offset: int = 0
    ) -> Page:
        async with self._lock:
            items = [
                inv
                for inv in self._invocations.values()
                if _matches_filter(inv, filter)
            ]
        total = len(items)
        items = list(reversed(items))  # newest first
        return Page(items=items[offset : offset + limit], total=total, offset=offset, limit=limit)

    async def count_by_status(self, statuses: list[TaskState] | tuple[TaskState, ...]) -> dict[str, int]:
        wanted = set(statuses)
        async with self._lock:
            counts: dict[str, int] = {}
            for inv in self._invocations.values():
                if inv.status in wanted:
                    counts[inv.status.value] = counts.get(inv.status.value, 0) + 1
            for status in wanted:
                counts.setdefault(status.value, 0)
            return counts

    async def insert_idempotent_invocation(
        self, invocation: TaskInvocation, *, key: str, expires_at: datetime
    ) -> TaskInvocation | None:
        async with self._lock:
            existing = self._idempotency.get(key)
            now = utcnow()
            if existing is not None and existing[1] > now:
                prior = self._invocations.get(existing[0])
                if prior is not None:
                    return prior
            self._idempotency[key] = (invocation.id, to_utc(expires_at))
            self._invocations[invocation.id] = invocation
            return None

    async def get_idempotent_invocation(self, key: str) -> TaskInvocation | None:
        async with self._lock:
            entry = self._idempotency.get(key)
            if entry is None or entry[1] <= utcnow():
                return None
            return self._invocations.get(entry[0])

    # -- executions --------------------------------------------------------
    async def claim_invocation(self, execution: ExecutionRecord) -> TaskInvocation | None:
        async with self._lock:
            invocation = self._invocations.get(execution.invocation_id)
            if invocation is None:
                return None
            now = utcnow()
            if invocation.status is TaskState.CLAIMED:
                for earlier_id in self._executions_by_invocation.get(invocation.id, ()):
                    earlier = self._executions[earlier_id]
                    expires = earlier.lease_expires_at
                    if (
                        earlier.status is ExecutionStatus.RUNNING
                        and expires is not None
                        and expires > now
                    ):
                        return None
            elif invocation.status is not TaskState.QUEUED:
                return None
            updated = invocation.copy_with(
                status=TaskState.CLAIMED,
                worker_id=execution.worker_id,
                attempts=execution.attempt,
                updated_at=now,
            )
            self._invocations[invocation.id] = updated
            self._insert_execution(execution)
            return updated

    async def start_execution(self, record: ExecutionRecord) -> None:
        async with self._lock:
            self._insert_execution(record)

    def _insert_execution(self, record: ExecutionRecord) -> None:
        """Store *record*, ending earlier claims; the lock is held."""
        for earlier_id in self._executions_by_invocation.get(record.invocation_id, ()):
            earlier = self._executions[earlier_id]
            if earlier.status is ExecutionStatus.RUNNING:
                earlier.status = ExecutionStatus.LOST
                earlier.finished_at = utcnow()
        self._executions[record.id] = record
        self._executions_by_invocation.setdefault(record.invocation_id, []).append(record.id)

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
        async with self._lock:
            record = self._executions.get(execution_id)
            if record is None or record.fence != fence:
                return False
            record.status = status
            record.error = error
            record.exc_type = exc_type
            record.traceback = traceback
            record.duration = duration
            record.result_ref = result_ref
            record.finished_at = finished_at or utcnow()
            return True

    async def renew_execution_lease(
        self, execution_id: str, *, fence: int, lease_seconds: float
    ) -> bool:
        async with self._lock:
            record = self._executions.get(execution_id)
            if (
                record is None
                or record.fence != fence
                or record.status is not ExecutionStatus.RUNNING
            ):
                return False
            record.lease_expires_at = utcnow() + timedelta(seconds=lease_seconds)
            return True

    async def get_execution_history(
        self, invocation_id: str, *, limit: int = 50, offset: int = 0
    ) -> Page:
        async with self._lock:
            ids = self._executions_by_invocation.get(invocation_id, [])
            records = [self._executions[i] for i in ids]
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    async def requeue_expired_claims(
        self, *, now: datetime, lease_seconds: float
    ) -> list[ExecutionRecord]:
        lost: list[ExecutionRecord] = []
        async with self._lock:
            for record in self._executions.values():
                if record.status is not ExecutionStatus.RUNNING:
                    continue
                expires = record.lease_expires_at
                if expires is None or expires > now:
                    continue
                record.status = ExecutionStatus.LOST
                record.finished_at = now
                lost.append(record)
                invocation = self._invocations.get(record.invocation_id)
                if invocation is not None and invocation.status in (
                    TaskState.CLAIMED,
                    TaskState.RUNNING,
                ):
                    self._invocations[record.invocation_id] = invocation.copy_with(
                        status=TaskState.QUEUED, worker_id=None, updated_at=now
                    )
        return lost

    # -- schedules ---------------------------------------------------------
    async def save_schedule(self, record: ScheduleRecord) -> None:
        await self._write_schedule(record)

    async def save_scheduled_invocation(
        self, invocation: TaskInvocation, schedule: ScheduleRecord
    ) -> None:
        await self._write_schedule(schedule, invocation)

    async def _write_schedule(
        self, record: ScheduleRecord, invocation: TaskInvocation | None = None
    ) -> None:
        async with self._lock:
            existing = self._schedules.get(record.id)
            if existing is not None and record.revision == existing.revision:
                # Mutation without explicit revision bump: bump for the caller.
                record.revision = existing.revision + 1
            record.updated_at = utcnow()
            self._schedules[record.id] = record
            if invocation is not None:
                self._invocations[invocation.id] = invocation

    async def compare_and_save_schedule(
        self, record: ScheduleRecord, *, expected_revision: int | None
    ) -> bool:
        async with self._lock:
            existing = self._schedules.get(record.id)
            if (existing.revision if existing is not None else None) != expected_revision:
                return False
            if existing is not None:
                record.revision = existing.revision + 1
                record.locked_by = existing.locked_by
                record.lease_expires_at = existing.lease_expires_at
            record.updated_at = utcnow()
            self._schedules[record.id] = record
            return True

    async def get_schedule(self, schedule_id: str) -> ScheduleRecord | None:
        async with self._lock:
            return self._schedules.get(schedule_id)

    async def list_schedules(
        self, *, status: ScheduleStatus | None = None, limit: int = 100, offset: int = 0
    ) -> Page:
        async with self._lock:
            items = [
                s
                for s in self._schedules.values()
                if status is None or s.status is status
            ]
        items = sorted(items, key=_schedule_sort_key)
        total = len(items)
        return Page(items=items[offset : offset + limit], total=total, offset=offset, limit=limit)

    async def update_schedule_status(self, schedule_id: str, status: ScheduleStatus) -> bool:
        async with self._lock:
            record = self._schedules.get(schedule_id)
            if record is None:
                return False
            record.status = status
            record.revision += 1
            record.updated_at = utcnow()
            return True

    async def delete_schedule(self, schedule_id: str) -> bool:
        async with self._lock:
            return self._schedules.pop(schedule_id, None) is not None

    async def claim_due_schedules(
        self, *, now: datetime, scheduler_id: str, lease_seconds: float, limit: int = 100
    ) -> list[ScheduleRecord]:
        claimed: list[ScheduleRecord] = []
        async with self._lock:
            due = sorted(
                (s for s in self._schedules.values() if s.next_run_at is not None),
                key=_schedule_sort_key,
            )
            for record in due:
                if len(claimed) >= limit:
                    break
                if record.status is not ScheduleStatus.ACTIVE:
                    continue
                assert record.next_run_at is not None
                if record.next_run_at > now:
                    continue
                if record.locked_by is not None and record.lease_expires_at is not None:
                    if record.lease_expires_at > now:
                        continue
                record.locked_by = scheduler_id
                record.lease_expires_at = now + timedelta(seconds=lease_seconds)
                claimed.append(dataclasses.replace(record))
        return claimed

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
        async with self._lock:
            record = self._schedules.get(schedule_id)
            if record is None or record.locked_by != scheduler_id:
                return False
            if expected_revision is not None and record.revision != expected_revision:
                # The schedule was modified while claimed; discard the stale
                # advancement but KEEP the claim: lease expiry is the recovery
                # path (release-for-a-non-claimant must not advance anything).
                return False
            record.locked_by = None
            record.lease_expires_at = None
            record.next_run_at = next_run_at
            record.run_count = run_count
            record.last_run_at = last_run_at
            record.revision += 1
            record.updated_at = utcnow()
            if status is not None:
                record.status = status
            return True

    # -- workers -----------------------------------------------------------
    async def register_worker(self, record: WorkerRecord) -> None:
        async with self._lock:
            self._workers[record.id] = record

    async def deregister_worker(self, worker_id: str) -> None:
        async with self._lock:
            record = self._workers.get(worker_id)
            if record is not None:
                record.status = "stopped"

    async def heartbeat_worker(
        self, worker_id: str, *, at: datetime, status: str | None = None
    ) -> bool:
        async with self._lock:
            record = self._workers.get(worker_id)
            if record is None:
                return False
            record.last_heartbeat = at
            if status is not None:
                record.status = status
            return True

    async def list_workers(self, *, limit: int = 100, offset: int = 0) -> Page:
        async with self._lock:
            records = list(self._workers.values())
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    async def find_lost_workers(
        self, *, heartbeat_timeout: float, now: datetime
    ) -> list[WorkerRecord]:
        cutoff = now.timestamp() - heartbeat_timeout
        async with self._lock:
            lost = [
                w
                for w in self._workers.values()
                if w.status in ("running", "ready", "starting")
                and (w.last_heartbeat is None or w.last_heartbeat.timestamp() < cutoff)
            ]
            for worker in lost:
                worker.status = "lost"
            return [dataclasses.replace(w) for w in lost]

    # -- dead letters --------------------------------------------------------
    async def save_dead_letter(self, record: DeadLetterRecord) -> None:
        async with self._lock:
            self._dead_letters[record.id] = record

    async def list_dead_letters(
        self, *, limit: int = 50, offset: int = 0, archived: bool | None = False
    ) -> Page:
        async with self._lock:
            records = [
                r
                for r in self._dead_letters.values()
                if archived is None or r.archived is archived
            ]
            records = sorted(
                records,
                key=lambda r: r.created_at or utcnow(),
                reverse=True,
            )
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    async def get_dead_letter(self, dead_letter_id: str) -> DeadLetterRecord | None:
        async with self._lock:
            return self._dead_letters.get(dead_letter_id)

    async def archive_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        async with self._lock:
            record = self._dead_letters.get(dead_letter_id)
            if record is None:
                return False
            record.archived = True
            record.archived_at = now
            return True

    async def discard_dead_letter(self, dead_letter_id: str) -> bool:
        async with self._lock:
            return self._dead_letters.pop(dead_letter_id, None) is not None

    async def resolve_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool:
        async with self._lock:
            record = self._dead_letters.get(dead_letter_id)
            if record is None or record.resolved:
                return False
            record.resolved = True
            record.resolved_at = now
            return True

    # -- audit log ------------------------------------------------------------
    async def append_audit(self, record: AuditRecord) -> None:
        async with self._lock:
            self._audit.append(record)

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
        async with self._lock:
            records = [
                r
                for r in self._audit
                if (action is None or r.action == action)
                and (target_type is None or r.target_type == target_type)
                and (target_id is None or r.target_id == target_id)
                and (tenant is None or r.tenant == tenant)
            ]
        records = list(reversed(records))  # newest first
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    # -- checkpoints -------------------------------------------------------------
    async def save_checkpoint(self, record: CheckpointRecord) -> None:
        async with self._lock:
            record.updated_at = utcnow()
            self._checkpoints[record.invocation_id] = record

    async def get_checkpoint(self, invocation_id: str) -> CheckpointRecord | None:
        async with self._lock:
            return self._checkpoints.get(invocation_id)

    async def delete_checkpoint(self, invocation_id: str) -> bool:
        async with self._lock:
            return self._checkpoints.pop(invocation_id, None) is not None

    # -- application events --------------------------------------------------------
    async def append_event(self, record: EventRecord) -> None:
        async with self._lock:
            self._events[record.id] = record

    async def get_event(self, event_id: str) -> EventRecord | None:
        async with self._lock:
            return self._events.get(event_id)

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
        async with self._lock:
            records = [
                r
                for r in self._events.values()
                if (event_type is None or r.event_type == event_type)
                and (since is None or (r.occurred_at is not None and r.occurred_at >= since))
                and (until is None or (r.occurred_at is not None and r.occurred_at <= until))
                and (dead_letter is None or r.dead_letter is dead_letter)
            ]
            records = sorted(records, key=lambda r: r.occurred_at or utcnow())
        total = len(records)
        return Page(items=records[offset : offset + limit], total=total, offset=offset, limit=limit)

    async def mark_event_consumed(self, consumer: str, event_id: str) -> bool:
        async with self._lock:
            consumers = self._event_consumers.setdefault(event_id, set())
            if consumer in consumers:
                return False
            consumers.add(consumer)
            return True

    async def list_event_consumers(self, event_id: str) -> list[str]:
        async with self._lock:
            return sorted(self._event_consumers.get(event_id, set()))

    # -- workflows -----------------------------------------------------------
    async def save_workflow_state(
        self,
        workflow_id: str,
        document: dict[str, Any],
        *,
        expected_revision: int | None = None,
    ) -> bool:
        # Copied in and out: callers edit documents before their save is decided.
        document = copy.deepcopy(document)
        async with self._lock:
            existing = self._workflows.get(workflow_id)
            if expected_revision is not None and (
                existing is None or existing.revision != expected_revision
            ):
                return False
            self._workflows[workflow_id] = WorkflowRecord(
                id=workflow_id,
                definition=document.get("definition", {}),
                state=document.get("state", {}),
                status=document.get("status", "running"),
                created_at=existing.created_at if existing else utcnow(),
                updated_at=utcnow(),
                revision=(existing.revision if existing else 0) + 1,
            )
            return True

    async def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None:
        async with self._lock:
            record = self._workflows.get(workflow_id)
            return None if record is None else _workflow_document(record)

    async def list_workflows(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> Page:
        async with self._lock:
            # Updates keep a workflow's position, so reversed insertion order is
            # newest first, like the SQLite backend.
            records = [
                w
                for w in reversed(self._workflows.values())
                if status is None or w.status == status
            ]
            items = [_workflow_document(w) for w in records[offset : offset + limit]]
        return Page(items=items, total=len(records), offset=offset, limit=limit)

    async def iter_workflows(
        self, statuses: Sequence[str], *, batch_size: int = 100
    ) -> AsyncIterator[list[dict[str, Any]]]:
        async with self._lock:
            ids = [w.id for w in self._workflows.values() if w.status in statuses]
        for start in range(0, len(ids), batch_size):
            async with self._lock:
                records = [self._workflows.get(i) for i in ids[start : start + batch_size]]
                batch = [_workflow_document(w) for w in records if w and w.status in statuses]
            if batch:
                yield batch

    # -- outbox ---------------------------------------------------------------
    async def consume_outbox(
        self,
        *,
        limit: int = 100,
        claimed_by: str | None = None,
        lease_seconds: float | None = None,
    ) -> list[OutboxRecord]:
        async with self._lock:
            now = utcnow()
            claimed: list[OutboxRecord] = []
            for record in self._outbox.values():
                if record.sent_at is not None:
                    continue
                if record.claimed_by is not None and record.lease_expires_at is not None:
                    if record.lease_expires_at > now:
                        continue
                if claimed_by is not None and lease_seconds is not None:
                    record.claimed_by = claimed_by
                    record.lease_expires_at = now + timedelta(seconds=lease_seconds)
                claimed.append(dataclasses.replace(record))
                if len(claimed) >= limit:
                    break
            return claimed

    async def mark_outbox_sent(self, outbox_ids: list[str] | tuple[str, ...]) -> None:
        async with self._lock:
            for oid in outbox_ids:
                record = self._outbox.get(oid)
                if record is not None:
                    record.sent_at = utcnow()
                    record.claimed_by = None
                    record.lease_expires_at = None

    async def record_outbox_failure(self, outbox_ids: Sequence[str], error: str) -> None:
        async with self._lock:
            for oid in outbox_ids:
                record = self._outbox.get(oid)
                if record is not None:
                    record.attempts += 1
                    record.last_error = error
                    record.claimed_by = None
                    record.lease_expires_at = None

    async def recover_expired_outbox(self, *, now: datetime) -> list[OutboxRecord]:
        async with self._lock:
            recovered: list[OutboxRecord] = []
            for record in self._outbox.values():
                if (
                    record.sent_at is None
                    and record.claimed_by is not None
                    and record.lease_expires_at is not None
                    and record.lease_expires_at <= now
                ):
                    record.claimed_by = None
                    record.lease_expires_at = None
                    recovered.append(dataclasses.replace(record))
            return recovered

    async def count_unsent_outbox(self) -> int:
        async with self._lock:
            return sum(1 for record in self._outbox.values() if record.sent_at is None)

    # -- maintenance ------------------------------------------------------------
    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        async with self._lock:
            expired_keys = [k for k, (_, exp) in self._idempotency.items() if exp <= now]
            for key in expired_keys:
                del self._idempotency[key]
            sent_ids = [
                oid
                for oid, record in self._outbox.items()
                if record.sent_at is not None and (record.created_at is None or record.created_at < now - timedelta(hours=1))
            ]
            for oid in sent_ids:
                del self._outbox[oid]
            return {"idempotency_keys": len(expired_keys), "outbox_rows": len(sent_ids)}

    async def delete_finished_invocations(
        self, *, before: datetime, limit: int = 200, cursor: str | None = None
    ) -> tuple[list[str], str | None]:
        start = int(cursor or 0)
        async with self._lock:
            batch = list(itertools.islice(self._invocations.values(), start, start + limit))
            old = [
                invocation
                for invocation in batch
                if invocation.status in FINISHED_STATES
                and max(
                    (
                        to_utc(at)
                        for at in (
                            invocation.finished_at,
                            invocation.updated_at,
                            invocation.created_at,
                        )
                        if at is not None
                    ),
                    default=before,
                )
                < before
            ]
            deleted: list[str] = []
            if old:
                needed = {
                    letter.invocation_id
                    for letter in self._dead_letters.values()
                    if not letter.resolved
                }
                needed.update(
                    str((schedule.options or {}).get("invocation_id"))
                    for schedule in self._schedules.values()
                    if schedule.status not in (ScheduleStatus.COMPLETED, ScheduleStatus.DELETED)
                )
                now = utcnow()
                needed.update(owner for owner, expires in self._idempotency.values() if expires > now)
                for invocation in old:
                    workflow = self._workflows.get(invocation.workflow_id or "")
                    if invocation.id in needed or (
                        workflow is not None and workflow.status not in FINISHED_WORKFLOWS
                    ):
                        continue
                    del self._invocations[invocation.id]
                    for execution_id in self._executions_by_invocation.pop(invocation.id, ()):
                        self._executions.pop(execution_id, None)
                    self._checkpoints.pop(invocation.id, None)
                    deleted.append(invocation.id)
        following = str(start + len(batch) - len(deleted)) if len(batch) == limit else None
        return deleted, following


def _schedule_sort_key(schedule: ScheduleRecord) -> float:
    return schedule.next_run_at.timestamp() if schedule.next_run_at else float("inf")


def _matches_filter(invocation: TaskInvocation, filter: InvocationFilter) -> bool:
    if filter.status is not None and invocation.status is not filter.status:
        return False
    if filter.statuses and invocation.status not in filter.statuses:
        return False
    if filter.task_name is not None and invocation.task_name != filter.task_name:
        return False
    if filter.queue is not None and invocation.queue != filter.queue:
        return False
    if filter.worker_id is not None and invocation.worker_id != filter.worker_id:
        return False
    if filter.tenant is not None and invocation.tenant != filter.tenant:
        return False
    if filter.correlation_id is not None and invocation.correlation_id != filter.correlation_id:
        return False
    if filter.schedule_id is not None and invocation.schedule_id != filter.schedule_id:
        return False
    if filter.workflow_id is not None and invocation.workflow_id != filter.workflow_id:
        return False
    if filter.tags and not set(filter.tags).intersection(invocation.tags):
        return False
    if filter.since is not None and invocation.created_at is not None and invocation.created_at < filter.since:
        return False
    if filter.until is not None and invocation.created_at is not None and invocation.created_at > filter.until:
        return False
    return True


def _message_to_dict(message: TaskMessage) -> dict[str, Any]:
    import base64

    return {
        "id": message.id,
        "invocation_id": message.invocation_id,
        "task_name": message.task_name,
        "queue": message.queue,
        "priority": message.priority,
        "attempt": message.attempt,
        "payload": base64.b64encode(message.payload).decode("ascii"),
        "format": message.format,
        "headers": dict(message.headers),
        "ready_at": message.ready_at.isoformat() if message.ready_at else None,
        "created_at": message.created_at.isoformat() if message.created_at else None,
        "delivery_count": message.delivery_count,
    }


# ====================================================================== #
# Results
# ====================================================================== #
class MemoryResultStore:
    """Dict-backed result store; data is process-local and volatile."""

    def __init__(self) -> None:
        self._results: dict[str, ResultRecord] = {}
        self._lock = asyncio.Lock()

    async def connect(self) -> None: ...
    async def close(self) -> None: ...

    async def save_result(self, record: ResultRecord) -> None:
        async with self._lock:
            record.created_at = record.created_at or utcnow()
            self._results[record.invocation_id] = record

    async def get_result(self, invocation_id: str) -> ResultRecord | None:
        async with self._lock:
            return self._results.get(invocation_id)

    async def delete_result(self, invocation_id: str) -> None:
        async with self._lock:
            self._results.pop(invocation_id, None)

    async def delete_results(self, invocation_ids: Sequence[str]) -> None:
        async with self._lock:
            for invocation_id in invocation_ids:
                self._results.pop(invocation_id, None)

    async def purge_expired(self, now: datetime) -> int:
        async with self._lock:
            expired = [
                iid
                for iid, record in self._results.items()
                if record.expires_at is not None and record.expires_at <= now
            ]
            for iid in expired:
                del self._results[iid]
            return len(expired)

    async def health(self) -> dict[str, Any]:
        return {"healthy": True, "backend": "memory"}


# ====================================================================== #
# Coordination primitives
# ====================================================================== #
class MemoryCoordination:
    """Process-local atomic primitives (locks, counters, lease sets)."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._locks: dict[str, tuple[str, int, datetime]] = {}  # key -> (owner, fence, expires)
        self._fences: dict[str, int] = {}
        self._windows: dict[str, dict[str, tuple[int, float]]] = {}  # key -> bucket -> (count, expires)
        self._events: dict[str, list[float]] = {}
        self._buckets: dict[str, tuple[float, float]] = {}  # key -> (tokens, last_refill_ts)
        self._lease_sets: dict[str, dict[str, float]] = {}  # key -> member -> expires

    async def now(self) -> datetime:
        return utcnow()

    def capabilities(self) -> dict[str, Any]:
        return {"distributed": False}

    async def connect(self) -> None:
        await asyncio.sleep(0)

    async def close(self) -> None:
        return None

    async def acquire_lock(
        self, key: str, *, owner: str, ttl: float, now: datetime
    ) -> object | None:
        async with self._lock:
            current = self._locks.get(key)
            if current is not None and current[2] > now:
                return None
            fence = self._fences.get(key, 0) + 1
            self._fences[key] = fence
            expires = now + timedelta(seconds=ttl)
            self._locks[key] = (owner, fence, expires)
            from taskflow.backends.base import FenceToken

            return FenceToken(key=key, owner=owner, fence=fence, expires_at=expires)

    async def release_lock(self, key: str, *, owner: str, fence: int) -> bool:
        async with self._lock:
            current = self._locks.get(key)
            if current is None or current[0] != owner or current[1] != fence:
                return False
            del self._locks[key]
            return True

    async def renew_lock(
        self, key: str, *, owner: str, fence: int, ttl: float, now: datetime
    ) -> datetime | None:
        async with self._lock:
            current = self._locks.get(key)
            if current is None or current[0] != owner or current[1] != fence:
                return None
            expires = now + timedelta(seconds=ttl)
            self._locks[key] = (owner, fence, expires)
            return expires

    async def incr_window_counter(
        self, key: str, *, window: float, now: datetime, amount: int = 1
    ) -> int:
        async with self._lock:
            buckets = self._windows.setdefault(key, {})
            now_ts = now.timestamp()
            bucket_id = str(int(now_ts // window))
            count, expires = buckets.get(bucket_id, (0, (int(now_ts // window) + 1) * window))
            count += amount
            buckets[bucket_id] = (count, expires)
            for stale in [b for b, (_, exp) in buckets.items() if exp <= now_ts]:
                del buckets[stale]
            return count

    async def record_and_count(
        self, key: str, *, window: float, now: datetime, limit_hint: int = 0
    ) -> int:
        async with self._lock:
            events = self._events.setdefault(key, [])
            now_ts = now.timestamp()
            cutoff = now_ts - window
            events[:] = [ts for ts in events if ts > cutoff]
            if 0 < limit_hint <= len(events):
                return len(events) + 1
            events.append(now_ts)
            return len(events)

    async def token_bucket_take(
        self, key: str, *, capacity: int, refill_rate: float, now: datetime, cost: int = 1
    ) -> tuple[bool, float]:
        async with self._lock:
            now_ts = now.timestamp()
            tokens, last = self._buckets.get(key, (float(capacity), now_ts))
            tokens = min(float(capacity), tokens + (now_ts - last) * refill_rate)
            if tokens >= cost:
                tokens -= cost
                self._buckets[key] = (tokens, now_ts)
                return True, 0.0
            needed = cost - tokens
            wait = needed / refill_rate if refill_rate > 0 else float("inf")
            self._buckets[key] = (tokens, now_ts)
            return False, wait

    async def lease_set_add(self, key: str, member: str, *, ttl: float, now: datetime) -> bool:
        async with self._lock:
            members = self._lease_sets.setdefault(key, {})
            expires = now.timestamp() + ttl
            for stale in [m for m, exp in members.items() if exp <= now.timestamp()]:
                del members[stale]
            if member in members:
                return False
            members[member] = expires
            return True

    async def lease_set_remove(self, key: str, member: str) -> bool:
        async with self._lock:
            members = self._lease_sets.get(key, {})
            return members.pop(member, None) is not None

    async def lease_set_try_add(
        self, key: str, member: str, *, limit: int, ttl: float, now: datetime
    ) -> bool:
        async with self._lock:
            members = self._lease_sets.setdefault(key, {})
            now_ts = now.timestamp()
            for stale in [m for m, exp in members.items() if exp <= now_ts]:
                del members[stale]
            if member in members or len(members) >= limit:
                return False
            members[member] = now_ts + ttl
            return True

    async def lease_set_renew(
        self, leases: Sequence[tuple[str, str]], *, ttl: float, now: datetime
    ) -> None:
        async with self._lock:
            for key, member in leases:
                members = self._lease_sets.get(key, {})
                if member in members:
                    members[member] = now.timestamp() + ttl

    async def lease_set_count(self, key: str, *, now: datetime) -> int:
        async with self._lock:
            members = self._lease_sets.get(key, {})
            for stale in [m for m, exp in members.items() if exp <= now.timestamp()]:
                del members[stale]
            return len(members)

    async def lease_set_has(self, key: str, member: str, *, now: datetime) -> bool:
        async with self._lock:
            members = self._lease_sets.get(key, {})
            expires = members.get(member)
            return expires is not None and expires > now.timestamp()

    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        async with self._lock:
            return {"memory_coordination": 0}

    async def health(self) -> dict[str, Any]:
        return {"healthy": True, "backend": "memory"}
