"""Persistence backend protocol.

Persistence is independent of queue transport (PRD 10): it owns durable
records (invocations, executions, schedules, workers, dead letters, workflow
state) and the coordination-sensitive atomic operations on them. Queue
delivery semantics live in the queue backend; results live in the result
store.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import TaskMessage
from taskflow.core.states import TaskState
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

__all__ = [
    "FINISHED_STATES",
    "FINISHED_WORKFLOWS",
    "InvocationFilter",
    "Page",
    "PersistenceBackend",
    "PersistenceCapabilities",
]


# What ``delete_finished_invocations`` may delete: invocations in these states,
# unless their workflow has a status other than these.
FINISHED_STATES = (
    TaskState.SUCCEEDED,
    TaskState.FAILED,
    TaskState.CANCELLED,
    TaskState.TIMED_OUT,
)
FINISHED_WORKFLOWS = ("completed", "failed", "cancelled", "compensated")


@dataclass(frozen=True, slots=True)
class PersistenceCapabilities:
    """Declared capabilities of a persistence implementation."""

    transactions: bool = False
    atomic_claim: bool = False
    outbox: bool = False
    migrations: bool = False
    durable: bool = False
    distributed: bool = False
    json_queries: bool = False
    dead_letter: bool = False
    idempotency: bool = False
    # ``transition_invocation(owner=...)`` is enforced atomically and
    # ``start_execution`` ends earlier claims on the same invocation.
    fenced_transitions: bool = False
    # ``transition_invocation`` takes ``headers``, ``scheduled_at``, ``dispatch``
    # and ``dead_letter``, and writes them in the same atomic operation.
    transition_effects: bool = False
    # ``delete_finished_invocations`` is implemented (``retention_days``).
    retention: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "transactions": self.transactions,
            "atomic_claim": self.atomic_claim,
            "outbox": self.outbox,
            "migrations": self.migrations,
            "durable": self.durable,
            "distributed": self.distributed,
            "json_queries": self.json_queries,
            "dead_letter": self.dead_letter,
            "idempotency": self.idempotency,
            "fenced_transitions": self.fenced_transitions,
            "transition_effects": self.transition_effects,
            "retention": self.retention,
        }


@dataclass(frozen=True, slots=True)
class Page:
    """A page of results with pagination metadata."""

    items: Sequence[Any]
    total: int
    offset: int
    limit: int


@dataclass(frozen=True, slots=True)
class InvocationFilter:
    """Filters for administrative listing of invocations.

    ``statuses`` matches any of several states. A backend that does not know it
    returns more than asked for, so callers check the states of what they get.
    """

    status: TaskState | None = None
    task_name: str | None = None
    queue: str | None = None
    worker_id: str | None = None
    tenant: str | None = None
    correlation_id: str | None = None
    schedule_id: str | None = None
    workflow_id: str | None = None
    tags: tuple[str, ...] = ()
    since: datetime | None = None
    until: datetime | None = None
    statuses: tuple[TaskState, ...] = ()


@runtime_checkable
class PersistenceBackend(Protocol):
    """Durable storage for taskflow records.

    Concurrency expectations: all compare-and-set style operations
    (``transition_invocation``, ``claim_due_schedules``, ``complete_execution``)
    must be atomic under concurrent access — use database transactions or
    equivalent primitive operations, never application-level check-then-write
    across separate calls.
    """

    # -- lifecycle -------------------------------------------------------
    async def connect(self) -> None: ...
    async def close(self) -> None: ...
    async def now(self) -> datetime: ...
    async def health(self) -> dict[str, Any]: ...
    def capabilities(self) -> PersistenceCapabilities: ...

    # -- invocations -----------------------------------------------------
    async def save_invocation(
        self, invocation: TaskInvocation, *, dispatch: TaskMessage | None = None
    ) -> None:
        """Insert or replace the record.

        When ``dispatch`` is provided and the backend supports the outbox
        capability, the invocation record and the dispatch intent are committed
        atomically.
        """
        ...

    async def get_invocation(self, invocation_id: str) -> TaskInvocation | None: ...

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
        """Atomic compare-and-set state transition.

        Returns the updated record, or ``None`` when the current status is not
        in ``expected_from`` (lost race) or the invocation does not exist.
        With *owner*, the same atomic operation also requires that execution to
        be running under that fence. Callers pass it only to backends that
        declare the ``fenced_transitions`` capability.
        A successful transition also replaces the record's *headers* and
        *scheduled_at*, puts *dispatch* into the outbox and stores *dead_letter*,
        all in the same atomic operation; a refused one writes none of them.
        Callers pass these only to backends that declare ``transition_effects``.
        ``None`` fields are left unchanged; pass explicit values to overwrite
        (including ``None`` where semantically needed).
        """
        ...

    async def update_invocation_fields(self, invocation_id: str, fields: dict[str, Any]) -> None:
        """Unconditional field update for non-critical metadata."""
        ...

    async def list_invocations(
        self, filter: InvocationFilter, *, limit: int = 50, offset: int = 0
    ) -> Page: ...

    async def count_by_status(self, statuses: Sequence[TaskState]) -> dict[str, int]: ...

    async def insert_idempotent_invocation(
        self, invocation: TaskInvocation, *, key: str, expires_at: datetime
    ) -> TaskInvocation | None:
        """Create the invocation unless an unexpired entry for *key* exists.

        Returns ``None`` when the key was claimed (deduplicated); the caller
        should then return the existing invocation instead. Atomic on capable
        backends (unique constraint / SET NX).
        """
        ...

    async def get_idempotent_invocation(self, key: str) -> TaskInvocation | None: ...

    # -- executions ------------------------------------------------------
    async def start_execution(self, record: ExecutionRecord) -> None:
        """Persist a new running execution.

        Atomically marks every other running execution of the invocation LOST,
        so an invocation has at most one owner.
        """
        ...

    async def complete_execution(
        self,
        execution_id: str,
        *,
        fence: int,
        status: Any,  # ExecutionStatus
        error: str | None = None,
        exc_type: str | None = None,
        traceback: str | None = None,
        duration: float | None = None,
        result_ref: str | None = None,
        finished_at: datetime | None = None,
    ) -> bool:
        """Finish an execution record; rejected (returns ``False``) when the
        supplied fence does not match the current claim (stale owner)."""
        ...

    async def claim_invocation(self, execution: ExecutionRecord) -> TaskInvocation | None:
        """Claim an invocation for *execution*, in one atomic operation.

        Moves the invocation to ``CLAIMED`` with the execution's worker and
        attempt, ends earlier running executions as ``LOST`` and stores the new
        one. Returns ``None``, changing nothing, unless the invocation is
        ``QUEUED``, or ``CLAIMED`` without a running execution whose lease is
        still valid (its worker died).
        """
        ...

    async def renew_execution_lease(
        self, execution_id: str, *, fence: int, lease_seconds: float
    ) -> bool:
        """Extend the lease of a running execution, in one atomic operation.

        Returns ``False``, changing nothing, when the execution is no longer
        running or *fence* does not match: the caller has lost ownership.
        """
        ...

    async def get_execution_history(
        self, invocation_id: str, *, limit: int = 50, offset: int = 0
    ) -> Page: ...

    async def requeue_expired_claims(self, *, now: datetime, lease_seconds: float) -> list[ExecutionRecord]:
        """Find executions still marked running with expired leases (their
        worker vanished), mark them LOST, and return their invocations to the
        queue (status QUEUED)."""
        ...

    # -- schedules -------------------------------------------------------
    async def save_schedule(self, record: ScheduleRecord) -> None: ...
    async def save_scheduled_invocation(
        self, invocation: TaskInvocation, schedule: ScheduleRecord
    ) -> None:
        """Save a one-off's run and its schedule: both are stored, or neither.

        Optional. Without it the scheduler calls ``save_invocation`` and then
        ``save_schedule``, and a process that dies in between leaves a run that
        never fires.
        """
        ...
    async def compare_and_save_schedule(
        self, record: ScheduleRecord, *, expected_revision: int | None
    ) -> bool:
        """Save *record* only if the stored one is as expected, atomically.

        ``None`` expects that no schedule has this id; otherwise the stored
        revision must equal ``expected_revision``. On success the revision is
        incremented (an insert keeps the record's own) and ``True`` returned;
        ``False`` means nothing was written. An update never changes the claim
        (``locked_by`` and its lease), which belongs to the engine holding it.
        """
        ...
    async def get_schedule(self, schedule_id: str) -> ScheduleRecord | None: ...
    async def list_schedules(
        self, *, status: Any | None = None, limit: int = 100, offset: int = 0
    ) -> Page: ...
    async def update_schedule_status(self, schedule_id: str, status: Any) -> bool: ...
    async def delete_schedule(self, schedule_id: str) -> bool: ...
    async def claim_due_schedules(
        self,
        *,
        now: datetime,
        scheduler_id: str,
        lease_seconds: float,
        limit: int = 100,
    ) -> list[ScheduleRecord]:
        """Atomically claim schedules whose ``next_run_at`` is due.

        A schedule is claimable when its lock is free or its lease expired.
        Claimed schedules carry ``locked_by=scheduler_id`` and a fresh lease.
        """
        ...

    async def release_schedule_claim(
        self,
        schedule_id: str,
        *,
        scheduler_id: str,
        next_run_at: datetime | None,
        run_count: int,
        last_run_at: datetime,
        status: Any | None = None,
        expected_revision: int | None = None,
    ) -> bool:
        """Release the claim after dispatching fires; advances schedule state.
        ``next_run_at=None`` clears the due time (event-driven schedules).

        When ``expected_revision`` is given and the schedule's current revision
        differs (someone updated/paused the schedule while it was claimed), the
        release is rejected and returns ``False`` — the stale advancement must
        be discarded by the caller (SCH-005). A successful release increments
        the revision.
        """
        ...

    # -- workers ---------------------------------------------------------
    async def register_worker(self, record: WorkerRecord) -> None: ...
    async def deregister_worker(self, worker_id: str) -> None: ...
    async def heartbeat_worker(
        self, worker_id: str, *, at: datetime, status: str | None = None
    ) -> bool: ...
    async def list_workers(self, *, limit: int = 100, offset: int = 0) -> Page: ...
    async def find_lost_workers(
        self, *, heartbeat_timeout: float, now: datetime
    ) -> list[WorkerRecord]:
        """Workers whose last heartbeat is older than the timeout."""
        ...

    # -- dead letters ----------------------------------------------------
    async def save_dead_letter(self, record: DeadLetterRecord) -> None: ...
    async def list_dead_letters(
        self, *, limit: int = 50, offset: int = 0, archived: bool | None = False
    ) -> Page:
        """List dead letters. ``archived=None`` returns all; default lists
        active (non-archived) letters."""
        ...

    async def get_dead_letter(self, dead_letter_id: str) -> DeadLetterRecord | None: ...
    async def archive_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool: ...
    async def discard_dead_letter(self, dead_letter_id: str) -> bool:
        """Permanently remove a dead letter (destructive; audit the call)."""
        ...

    async def resolve_dead_letter(self, dead_letter_id: str, *, now: datetime) -> bool: ...

    # -- audit log (append-only, PRD 17.4) --------------------------------
    async def append_audit(self, record: AuditRecord) -> None: ...
    async def list_audit(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        action: str | None = None,
        target_type: str | None = None,
        target_id: str | None = None,
        tenant: str | None = None,
    ) -> Page: ...

    # -- checkpoints (PRD 5.5) ---------------------------------------------
    async def save_checkpoint(self, record: CheckpointRecord) -> None:
        """Atomically upsert the checkpoint for an invocation."""
        ...

    async def get_checkpoint(self, invocation_id: str) -> CheckpointRecord | None: ...
    async def delete_checkpoint(self, invocation_id: str) -> bool: ...

    # -- application event log (PRD 7) -------------------------------------
    async def append_event(self, record: EventRecord) -> None: ...
    async def get_event(self, event_id: str) -> EventRecord | None: ...
    async def list_events(
        self,
        *,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        dead_letter: bool | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Page: ...
    async def mark_event_consumed(self, consumer: str, event_id: str) -> bool:
        """Record that *consumer* processed *event_id* exactly once.

        Returns ``True`` when this consumer had not seen the event before,
        ``False`` when it is a redelivery (deduplicated).
        """
        ...

    async def list_event_consumers(self, event_id: str) -> list[str]: ...

    # -- workflows -------------------------------------------------------
    async def save_workflow_state(
        self,
        workflow_id: str,
        document: dict[str, Any],
        *,
        expected_revision: int | None = None,
    ) -> bool:
        """Store a workflow document; every save bumps its ``revision``.

        The stored document carries the new number under ``"revision"``,
        whatever *document* holds. A document stored without one (written
        before revisions existed) counts as revision ``0``.

        With ``expected_revision`` the save is an atomic compare-and-set: it
        returns ``False`` and writes nothing when the workflow is missing or
        its stored revision differs. Without it the save is unconditional.
        """
        ...

    async def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None: ...
    async def list_workflows(self, *, status: str | None = None, limit: int = 50, offset: int = 0) -> Page:
        """One page of workflow documents, newest first.

        Ordered by creation time, then by id, so saving a workflow again never
        moves it and pages do not overlap while no workflow is added.
        Items are the same ``dict`` documents ``get_workflow_state`` returns,
        never backend-specific record objects. The list changes between pages;
        use ``iter_workflows`` to visit every workflow.
        """
        ...

    def iter_workflows(
        self, statuses: Sequence[str], *, batch_size: int = 100
    ) -> AsyncIterator[list[dict[str, Any]]]:
        """Every workflow document with one of *statuses*, in batches.

        Holds at most one batch of documents in memory and may stay suspended
        between batches for as long as the caller likes (up to an hour on
        Redis). A workflow that has one of *statuses* during the whole
        iteration is returned exactly once, even if it moves from one of them
        to another. One that enters or leaves them meanwhile may be left out.
        The order is unspecified.
        """
        ...

    # -- outbox ----------------------------------------------------------
    async def consume_outbox(
        self,
        *,
        limit: int = 100,
        claimed_by: str | None = None,
        lease_seconds: float | None = None,
    ) -> list[OutboxRecord]:
        """Claim unsent dispatch intents.

        With ``lease_seconds`` the claim is lease-based: rows are marked with
        ``claimed_by`` and a lease expiry, and expired claims become eligible
        for recovery (REL-004). Without it, rows are claimed unconditionally.
        """
        ...

    async def mark_outbox_sent(self, outbox_ids: Sequence[str]) -> None: ...

    async def record_outbox_failure(self, outbox_ids: Sequence[str], error: str) -> None:
        """Release claimed rows after a publication failure (retry with backoff
        is the dispatcher's job); increments attempts and stores the error."""
        ...

    async def recover_expired_outbox(self, *, now: datetime) -> list[OutboxRecord]:
        """Re-claim intent rows whose dispatcher lease expired (REL-004)."""
        ...

    async def count_unsent_outbox(self) -> int:
        """Backlog gauge for observability (PRD 14.3)."""
        ...

    # -- maintenance -----------------------------------------------------
    async def cleanup(self, *, now: datetime) -> dict[str, int]:
        """Expire idempotency keys, purge old outbox rows, prune counters.

        Returns counts of removed rows per category (observability).
        """
        ...

    async def delete_finished_invocations(
        self, *, before: datetime, limit: int = 200, cursor: str | None = None
    ) -> tuple[list[str], str | None]:
        """Delete old finished invocations among the next *limit* or so records.

        Called only on backends that declare the ``retention`` capability.
        Deletes an invocation with its executions and checkpoint (and its result,
        if this backend also holds the results) when its state is one of
        ``FINISHED_STATES`` and it was last changed before *before*. It stays
        while any of these needs it:

        - an unresolved dead letter, archived or not;
        - its workflow, unless that has one of the ``FINISHED_WORKFLOWS`` statuses;
        - a schedule that is neither completed nor deleted and names it in
          ``options["invocation_id"]``;
        - an idempotency key that has not expired.

        The state is checked in the same atomic operation that deletes, so an
        invocation retried meanwhile stays. Returns the deleted ids and the
        cursor for the next call, ``None`` after the last record. Several
        schedulers may call it at the same time.
        """
        ...
