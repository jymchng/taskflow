"""Worker runtime: claims, executes and acknowledges tasks.

Acknowledgement strategy (PRD 31.3) — the default favors reliable recovery:

1. claim a message from the queue (lease acquired);
2. atomically move the invocation record into ``CLAIMED`` — a lost race means
   another delivery already handled it, so the message is acked *without
   executing* (duplicate delivery protection);
3. execute, keeping the queue lease renewed while running;
4. atomically move the invocation into its terminal (or ``RETRYING``) state;
   the move also requires this worker's own execution to be the running one,
   so a lost race means ownership was lost (lease expired, another worker
   claimed) — the stale worker raises ``LeaseLostError`` and **never
   acknowledges or persists results**;
5. only after the record transition and result persistence succeed is the
   message acknowledged.

Consequences: delivery is **at-least-once**. A crash between steps 4 and 5
causes a redelivery whose claim attempt finds a terminal record and acks
without re-executing business logic. Exactly-once execution is *not* claimed;
combine at-least-once delivery with ``idempotency_key`` for business-level
deduplication.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import socket
import time
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from taskflow._utils import new_id, utcnow
from taskflow.checkpoints import CheckpointManager
from taskflow.config.settings import AdaptiveConcurrencyConfig
from taskflow.core.context import CheckpointAccessor, TaskContext
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import ClaimedMessage, Headers, TaskMessage
from taskflow.core.states import ExecutionStatus, TaskState, WorkerState
from taskflow.events.events import (
    TaskCancelled,
    TaskDeadLettered,
    TaskFailed,
    TaskRetried,
    TaskSoftTimedOut,
    TaskStarted,
    TaskSucceeded,
    TaskTimedOut,
    WorkerStarted,
    WorkerStopped,
)
from taskflow.exceptions import (
    DeserializationError,
    LeaseLostError,
    TaskNotFoundError,
)
from taskflow.execution.executor import ExecutionOutcome
from taskflow.persistence.models import (
    DeadLetterRecord,
    ExecutionClaim,
    ExecutionRecord,
    WorkerRecord,
)
from taskflow.results.protocols import ResultRecord
from taskflow.retry.policies import RetryPolicy
from taskflow.worker.adaptive import AdaptiveConcurrencyController, ResizableSemaphore
from taskflow.worker.heartbeat import HeartbeatManager

logger = logging.getLogger("taskflow.worker")
_task_logger = logging.getLogger("taskflow.task")

# Reused transition guards: allocating a frozenset per claim/finalize is pure
# overhead on the hot path.
_FROM_QUEUED = frozenset({TaskState.QUEUED})
_FROM_CLAIMABLE = frozenset({TaskState.QUEUED, TaskState.CLAIMED})
_FROM_CLAIMED = frozenset({TaskState.CLAIMED})
_FROM_RUNNING = frozenset({TaskState.RUNNING})
# States only a running attempt leads out of.
_STRANDABLE = frozenset({TaskState.RUNNING, TaskState.RETRYING})
_FROM_EXECUTING = frozenset({TaskState.CLAIMED, TaskState.RUNNING})
# Records in these states still need a message to make progress.
_NEEDS_MESSAGE = frozenset(
    {TaskState.QUEUED, TaskState.CLAIMED, TaskState.RUNNING, TaskState.RETRYING}
)

# Longest wait before a message deferred behind a RUNNING record is retried.
_MAX_DEFER_SECONDS = 5.0
# How long a draining worker waits for a cancelled attempt to unwind.
_ABANDON_TIMEOUT = 5.0

__all__ = ["Worker"]


class _ClaimLostError(LeaseLostError):
    """Raised by the worker itself, never by task or middleware code."""


class Worker:
    """Consumes tasks from queues and executes them.

    Args:
        scheduler: A configured (and started) :class:`taskflow.Scheduler`.
        queues: Queue names to consume.
        concurrency: Maximum simultaneously executing tasks (the starting
            limit when adaptive concurrency is enabled).
        adaptive: Optional adaptive-concurrency settings. When enabled the
            pool grows/shrinks between the configured hard bounds based on
            p95 task latency; when omitted the concurrency stays fixed.
        lease_seconds: Queue visibility lease per claimed message.
        heartbeat_interval: Seconds between heartbeats / lease renewals.
        poll_timeout: Dequeue wait per loop iteration.
        drain_grace: Default grace period for graceful shutdown.
        name: Optional stable worker name (defaults to host/pid/uuid based id).
    """

    def __init__(
        self,
        *,
        scheduler: Any,
        queues: list[str] | tuple[str, ...] = ("default",),
        concurrency: int = 10,
        adaptive: AdaptiveConcurrencyConfig | None = None,
        lease_seconds: float = 300.0,
        heartbeat_interval: float = 30.0,
        poll_timeout: float = 1.0,
        drain_grace: float = 30.0,
        name: str | None = None,
        # Advanced execution (PRD 5.1/5.2/10.5): the execution profiles this
        # worker can serve (None = all) and its resource capacity. Tasks whose
        # profile/resources don't match are requeued, never claimed here.
        profiles: Sequence[str] | None = None,
        resources: Mapping[str, float] | None = None,
        mismatch_backoff: float = 0.05,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        self._scheduler = scheduler
        self._queues = tuple(queues)
        # One controller always exists: even with adaptation disabled it keeps
        # the latency window that pool metrics report. The gate is the single
        # source of truth for the current limit.
        self._adaptive = AdaptiveConcurrencyController(
            adaptive or AdaptiveConcurrencyConfig(), initial=concurrency
        )
        self._capacity = ResizableSemaphore(self._adaptive.limit)
        self._lease_seconds = lease_seconds
        self._poll_timeout = poll_timeout
        self._drain_grace = drain_grace
        self._profiles = frozenset(profiles) if profiles is not None else None
        self._resources = {str(k): float(v) for k, v in (resources or {}).items()}
        self._mismatch_backoff = mismatch_backoff
        self._worker_id = name or f"wrk_{socket.gethostname()}_{os.getpid()}_{uuid.uuid4().hex[:8]}"
        self._process_task_name = f"taskflow-worker-{self._worker_id}"
        self._state = WorkerState.INITIALIZING
        self._active: set[asyncio.Task[None]] = set()
        self._task_started: dict[asyncio.Task[None], float] = {}
        #: Active tasks whose attempt has ended and whose outcome is being saved.
        self._saving: set[asyncio.Task[Any]] = set()
        self._loop_task: asyncio.Task[None] | None = None
        self._stop_requested = asyncio.Event()
        self._fenced = self._supports_fencing()
        self._effects = getattr(scheduler.persistence.capabilities(), "transition_effects", False)
        self._heartbeat = HeartbeatManager(
            persistence=scheduler.persistence,
            queue=scheduler.queue,
            worker_id=self._worker_id,
            interval=heartbeat_interval,
            renew_slots=scheduler.limits.renew_slots,
        )
        scheduler.limits.keep_slots_for(lease_seconds)
        self.counts: dict[str, int] = {
            "claimed": 0,
            "succeeded": 0,
            "failed": 0,
            "retried": 0,
            "cancelled": 0,
            "timed_out": 0,
            "dead_lettered": 0,
            "skipped_stale": 0,
            "deferred": 0,
        }

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #
    @property
    def id(self) -> str:
        return self._worker_id

    @property
    def state(self) -> WorkerState:
        return self._state

    @property
    def queues(self) -> tuple[str, ...]:
        return self._queues

    @property
    def concurrency(self) -> int:
        """The current concurrency limit (adapts between the configured bounds)."""
        return self._capacity.limit

    @property
    def active_count(self) -> int:
        return sum(1 for task in self._active if not task.done())

    def health(self) -> dict[str, Any]:
        return {
            "worker_id": self._worker_id,
            "state": self._state.value,
            "queues": list(self._queues),
            "concurrency": self.concurrency,
            "active": self.active_count,
            "counts": dict(self.counts),
            "adaptive": self._adaptive.snapshot(),
        }

    async def pool_metrics(self) -> dict[str, Any]:
        """Live pool metrics: concurrency, counters, queue depth and p95.

        Queue depth is read from the queue backend (best effort: a backend
        failure leaves it empty rather than breaking the admin endpoint).
        """
        depths: dict[str, int] = {}
        try:
            raw_depths = await self._scheduler.queue.depths(self._queues)
            depths = {str(k): int(v) for k, v in raw_depths.items()}
        except Exception:
            logger.debug("could not read queue depths for pool metrics", exc_info=True)
        counts = dict(self.counts)
        # Attempts that reached a terminal local outcome: success, retry,
        # cancellation or failure (a timed-out attempt is already in failed).
        executed = counts["succeeded"] + counts["failed"] + counts["cancelled"] + counts["retried"]
        adaptive = self._adaptive.snapshot()
        return {
            "worker_id": self._worker_id,
            "state": self._state.value,
            "queues": list(self._queues),
            "concurrency": self.concurrency,
            "active": self.active_count,
            "claimed": counts["claimed"],
            "executed": executed,
            "failed": counts["failed"],
            "queue_depth": sum(depths.values()),
            "queue_depths": depths,
            "p95_latency_ms": adaptive["p95_latency_ms"],
            "counts": counts,
            "adaptive": adaptive,
        }

    async def start(self) -> None:
        if self._state not in (WorkerState.INITIALIZING, WorkerState.STOPPED):
            raise RuntimeError(f"cannot start worker in state {self._state.value}")
        self._state = WorkerState.STARTING
        await self._scheduler._ensure_started()
        await self._scheduler.persistence.register_worker(
            WorkerRecord(
                id=self._worker_id,
                hostname=socket.gethostname(),
                pid=os.getpid(),
                status="running",
                concurrency=self.concurrency,
                queues=self._queues,
                started_at=utcnow(),
                last_heartbeat=utcnow(),
                capabilities={
                    "executor": getattr(self._scheduler.executor, "name", "unknown"),
                    "profiles": sorted(self._profiles) if self._profiles is not None else ["*"],
                    "resources": dict(self._resources),
                },
                version=_version(),
            )
        )
        self._heartbeat.start()
        self._state = WorkerState.RUNNING
        self._stop_requested.clear()
        self._emit(
            WorkerStarted(worker_id=self._worker_id, queues=self._queues, concurrency=self.concurrency)
        )
        self._loop_task = asyncio.create_task(
            self._loop(), name=self._process_task_name
        )

    async def run(self) -> None:
        """Start and block until :meth:`stop` or a stop signal arrives."""
        from taskflow.worker.shutdown import install_signal_handlers

        install_signal_handlers(self.request_stop)
        await self.start()
        await self._stop_requested.wait()
        await self.stop(grace=self._drain_grace)

    def request_stop(self) -> None:
        """Signal the worker to drain and stop (signal-safe, synchronous)."""
        self._stop_requested.set()

    async def stop(self, *, grace: float | None = None) -> None:
        """Graceful shutdown: stop claiming, drain, cancel leftovers, deregister."""
        if self._state in (WorkerState.DRAINING, WorkerState.STOPPED):
            return
        grace = self._drain_grace if grace is None else grace
        self._state = WorkerState.DRAINING
        self._stop_requested.set()
        pending = [t for t in self._active if not t.done()]
        if pending:
            _, still = await asyncio.wait(set(pending), timeout=grace)
            # An attempt that has ended is no longer cancelled right away: that
            # would leave a succeeded task without its result.
            saving = still & self._saving
            for task in still - saving:
                task.cancel()
            if saving:
                _, unsaved = await asyncio.wait(saving, timeout=_ABANDON_TIMEOUT)
                for task in unsaved:
                    task.cancel()
            await asyncio.gather(*still, return_exceptions=True)
        await self._join_loop()
        await self._heartbeat.stop()
        try:
            await self._scheduler.persistence.heartbeat_worker(
                self._worker_id, at=utcnow(), status="stopped"
            )
            await self._scheduler.persistence.deregister_worker(self._worker_id)
        except Exception:
            logger.warning("could not deregister worker %s cleanly", self._worker_id, exc_info=True)
        self._state = WorkerState.STOPPED
        self._emit(WorkerStopped(worker_id=self._worker_id))

    async def _join_loop(self) -> None:
        """Wait for the claim loop to end, so that nothing is claimed afterwards.

        It ends by itself after the current poll. Cancelling is the last resort:
        a message claimed at that moment stays invisible until its lease expires.
        """
        loop_task = self._loop_task
        if loop_task is None:
            return
        _, running = await asyncio.wait({loop_task}, timeout=_ABANDON_TIMEOUT)
        if running:
            loop_task.cancel()
            await asyncio.wait({loop_task}, timeout=_ABANDON_TIMEOUT)

    # ------------------------------------------------------------------ #
    # Claim loop
    # ------------------------------------------------------------------ #
    async def _loop(self) -> None:
        try:
            while self._state is WorkerState.RUNNING and not self._stop_requested.is_set():
                # Reserve capacity *before* claiming: a message is never held
                # (lease ticking) while waiting for a free slot, and a lowered
                # limit stops new claims immediately (graceful scale-down).
                await self._capacity.acquire()
                if self._state is not WorkerState.RUNNING or self._stop_requested.is_set():
                    self._capacity.release()
                    break
                try:
                    claimed = await self._scheduler.queue.dequeue(
                        queues=self._queues,
                        timeout=self._poll_timeout,
                        lease_seconds=self._lease_seconds,
                    )
                except asyncio.CancelledError:
                    self._capacity.release()
                    raise
                except Exception as exc:
                    self._capacity.release()
                    logger.warning("dequeue failed (%r); retrying after backoff", exc)
                    self._apply_adaptive_limit(self._adaptive.record_error("dequeue_error"))
                    await asyncio.sleep(min(2.0, self._poll_timeout))
                    continue
                if claimed is None:
                    self._capacity.release()
                    continue
                if self._stop_requested.is_set() or self._state is not WorkerState.RUNNING:
                    # Draining: hand the claim back instead of starting work
                    # that shutdown is not waiting for.
                    await self._return_message(claimed)
                    self._capacity.release()
                    break
                task = asyncio.create_task(self._process(claimed), name=self._process_task_name)
                self._task_started[task] = time.perf_counter()
                self._active.add(task)
                task.add_done_callback(self._on_task_done)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("worker %s loop crashed", self._worker_id)
            self._state = WorkerState.FAILED

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        self._active.discard(task)
        self._saving.discard(task)
        started = self._task_started.pop(task, None)
        latency = (time.perf_counter() - started) if started is not None else 0.0
        failed = False
        if not task.cancelled():
            exc = task.exception()
            if exc is not None and not isinstance(exc, asyncio.CancelledError):
                failed = True
                logger.error("task processing crashed: %r", exc, exc_info=exc)
        # Release first: a growth decision can then wake waiters immediately.
        self._capacity.release()
        if not task.cancelled():
            self._apply_adaptive_limit(self._adaptive.observe(latency, failed=failed))

    def _apply_adaptive_limit(self, limit: int) -> None:
        """Apply a (controller or operator) limit to the capacity gate."""
        previous = self._capacity.limit
        if limit == previous:
            return
        self._capacity.set_limit(limit)
        logger.info("worker %s concurrency %d -> %d", self._worker_id, previous, limit)

    def set_concurrency_limit(self, limit: int) -> None:
        """Retarget the pool size manually (operator override).

        Lowering the limit is graceful: no new claim starts until in-flight
        tasks bring the pool under the new limit, and nothing is cancelled.
        With adaptive concurrency enabled the controller may adapt again from
        this value on the next observations.
        """
        if limit < 1:
            raise ValueError("limit must be >= 1")
        self._apply_adaptive_limit(self._adaptive.set_limit(limit))

    # ------------------------------------------------------------------ #
    # Per-message processing
    # ------------------------------------------------------------------ #
    async def _process(self, claimed: ClaimedMessage) -> None:
        message = claimed.message
        scheduler = self._scheduler
        persistence = scheduler.persistence
        self.counts["claimed"] += 1

        try:
            definition = scheduler.registry.get(message.task_name)
        except TaskNotFoundError:
            await self._dead_letter_unknown_task(claimed)
            return

        invocation = await persistence.get_invocation(message.invocation_id)
        if invocation is None:
            logger.error("message %s references unknown invocation %s", message.id, message.invocation_id)
            await self._safe_ack(claimed)
            return

        # Capability matching (PRD 5.1/5.2/10.5): profiles and resources are
        # resolved against this worker's advertised capabilities. A mismatch
        # requeues the message (no claim, no execution, no fault counting).
        if not self._can_serve(definition):
            await self._return_message(claimed)
            await asyncio.sleep(self._mismatch_backoff)  # avoid a hot mismatch loop
            return

        # Queue-wait deadline (PRD 5.3): refuse executions whose wait budget
        # expired before they could start; they become TIMED_OUT, not FAILED.
        # A claimed one is no longer waiting: the claim below decides about it.
        queue_wait_expired, waited = self._queue_wait_expired(invocation, definition)
        if queue_wait_expired and invocation.status is not TaskState.CLAIMED:
            await self._expire_queue_wait(claimed, invocation, definition, waited)
            return

        # Atomic duplicate-delivery guard.
        execution_id = new_id("exe")
        started_at = utcnow()
        updated = await self._claim(
            ExecutionRecord(
                id=execution_id,
                invocation_id=message.invocation_id,
                attempt=message.attempt + 1,
                worker_id=self._worker_id,
                started_at=started_at,
                fence=claimed.lease.fence,
                lease_expires_at=claimed.lease.expires_at,
            )
        )
        if updated is None:
            await self._settle_unclaimable(claimed)
            return

        timeout = self._effective_timeout(invocation, definition)
        context = self._build_context(updated, execution_id, started_at, timeout, definition)
        self._heartbeat.track(
            claimed, context, lease_seconds=self._lease_seconds, execution_id=execution_id
        )

        outcome: ExecutionOutcome | None = None
        slots = scheduler.limits.slots(execution_id)
        soft_timeout_task: asyncio.Task[None] | None = None
        try:
            try:
                await slots.acquire(
                    definition, queue=invocation.queue, grouping_key=invocation.tenant
                )
                # Critical middleware: a raised exception fails the attempt.
                if len(scheduler.middlewares):
                    await scheduler.middlewares.run_before_execution(context, definition)
                await self._transition_owned(
                    claimed,
                    execution_id,
                    to_status=TaskState.RUNNING,
                    expected_from=_FROM_CLAIMED,
                    started_at=started_at,
                )
                self._emit(
                    TaskStarted(
                        invocation_id=invocation.id,
                        task_name=invocation.task_name,
                        worker_id=self._worker_id,
                        attempt=updated.attempts,
                    )
                )
                soft_timeout_task = self._start_soft_timeout_watch(invocation, definition)
                outcome = await self._execute_with_breaker(definition, updated, context, timeout)
            except asyncio.CancelledError:
                # Worker shutdown: hand the task back for fast redelivery.
                await self._hand_back(claimed, execution_id)
                raise
            except _ClaimLostError:
                if not await self._settle_cancelled(claimed, execution_id):
                    self._discard_stale(message.invocation_id)
                return
            except Exception as exc:
                outcome = ExecutionOutcome(status="failed", exception=exc)
        finally:
            current = asyncio.current_task()
            if current is not None:
                self._saving.add(current)
            if soft_timeout_task is not None:
                soft_timeout_task.cancel()
            self._heartbeat.untrack(execution_id)
            await slots.release()

        assert outcome is not None
        try:
            await self._finalize(claimed, updated, definition, context, execution_id, outcome)
        except LeaseLostError:
            self._discard_stale(message.invocation_id)

    async def _claim(self, execution: ExecutionRecord) -> TaskInvocation | None:
        persistence = self._scheduler.persistence
        claim = getattr(persistence, "claim_invocation", None)
        if claim is not None:
            updated: TaskInvocation | None = await claim(execution)
            return updated
        # Third-party backend predating atomic claims. A claim without an
        # execution record cannot be recovered, so it must stay claimable here.
        updated = await persistence.transition_invocation(
            execution.invocation_id,
            to_status=TaskState.CLAIMED,
            expected_from=_FROM_CLAIMABLE,
            worker_id=execution.worker_id,
            attempts=execution.attempt,
        )
        if updated is not None:
            await persistence.start_execution(execution)
        return updated

    def _supports_fencing(self) -> bool:
        persistence = self._scheduler.persistence
        if getattr(persistence.capabilities(), "fenced_transitions", False):
            return True
        logger.warning(
            "%s does not declare fenced_transitions: a worker that lost its lease can still "
            "overwrite the outcome of the worker that took over",
            type(persistence).__name__,
        )
        return False

    async def _transition_owned(
        self, claimed: ClaimedMessage, execution_id: str, **changes: Any
    ) -> TaskInvocation:
        """Move the invocation only while this attempt still owns it.

        Raises :class:`LeaseLostError` otherwise. On a backend without
        ``fenced_transitions`` only the status is compared.
        """
        if self._fenced:
            changes["owner"] = ExecutionClaim(execution_id, claimed.lease.fence)
        invocation_id = claimed.message.invocation_id
        updated = await self._transition(invocation_id, **changes)
        if updated is None:
            raise _ClaimLostError(
                f"invocation {invocation_id} is no longer owned by {execution_id}"
            )
        return updated

    async def _transition(
        self, invocation_id: str, *, dead_letter: DeadLetterRecord | None = None, **changes: Any
    ) -> TaskInvocation | None:
        """Move the invocation, storing its *dead_letter* only if that succeeds.

        Both are one atomic operation, except on a third-party backend without
        ``transition_effects``: a crash in between loses the dead letter there.
        """
        persistence = self._scheduler.persistence
        if dead_letter is not None and self._effects:
            changes["dead_letter"] = dead_letter
        updated: TaskInvocation | None = await persistence.transition_invocation(
            invocation_id, **changes
        )
        if updated is not None and dead_letter is not None and not self._effects:
            await persistence.save_dead_letter(dead_letter)
        return updated

    def _discard_stale(self, invocation_id: str) -> None:
        logger.warning("lost ownership of invocation %s; discarding local result", invocation_id)
        self.counts["skipped_stale"] += 1

    async def _settle_cancelled(self, claimed: ClaimedMessage, execution_id: str) -> bool:
        """Finish an attempt whose task was cancelled before its body started."""
        persistence = self._scheduler.persistence
        invocation = await persistence.get_invocation(claimed.message.invocation_id)
        if invocation is None or invocation.status is not TaskState.CANCELLED:
            return False
        await persistence.complete_execution(
            execution_id,
            fence=claimed.lease.fence,
            status=ExecutionStatus.FAILED,
            error="cancelled",
            exc_type="TaskCancelledError",
            finished_at=utcnow(),
        )
        await self._safe_ack(claimed)
        self.counts["cancelled"] += 1
        return True

    async def _settle_unclaimable(self, claimed: ClaimedMessage) -> None:
        """Ack a stale duplicate, or defer a message that is still needed."""
        if await self._defer_if_needed(claimed):
            return
        self.counts["skipped_stale"] += 1
        await self._safe_ack(claimed)

    async def _defer_if_needed(self, claimed: ClaimedMessage) -> bool:
        """Return the message to the queue while its invocation is unfinished.

        A message can be redelivered while the record is still RUNNING: its
        owner crashed and recovery has not reached the record yet, or the owner
        is alive and this is a duplicate. The two cannot be told apart here, so
        the message is neither acked (the invocation could never run again) nor
        used to take the record over. Once the record is QUEUED again a later
        delivery claims it; once it is terminal a later delivery is acked.

        Recovery only requeues an invocation together with its running attempt. A
        RETRYING record whose owner is gone, or a RUNNING one whose attempt was
        already declared lost (an interrupted recovery of an earlier version on
        Redis), would wait forever, so this message requeues it.
        """
        message = claimed.message
        invocation = await self._scheduler.persistence.get_invocation(message.invocation_id)
        if invocation is None or invocation.status not in _NEEDS_MESSAGE:
            return False
        self.counts["deferred"] += 1
        if invocation.status in _STRANDABLE and await self._attempts_ended(message.invocation_id):
            logger.info(
                "invocation %s was left %s without a running attempt; requeueing it",
                message.invocation_id,
                invocation.status.value,
            )
            await self._scheduler.persistence.transition_invocation(
                message.invocation_id,
                to_status=TaskState.QUEUED,
                expected_from=frozenset({invocation.status}),
            )
            await self._return_message(claimed)
            return True
        delay = min(_MAX_DEFER_SECONDS, self._lease_seconds / 2)
        logger.info(
            "invocation %s is %s on worker %s; retrying message %s in %.1fs",
            message.invocation_id,
            invocation.status.value,
            invocation.worker_id,
            message.id,
            delay,
        )
        await self._return_message(claimed, delay=delay)
        return True

    async def _attempts_ended(self, invocation_id: str) -> bool:
        """Whether every attempt has finished or been declared lost."""
        persistence = self._scheduler.persistence
        page = await persistence.get_execution_history(invocation_id, limit=1)
        if page.total and page.total > 1:  # oldest first: look at the latest ones
            page = await persistence.get_execution_history(
                invocation_id, limit=50, offset=max(0, page.total - 50)
            )
        return bool(page.items) and all(
            attempt.status is not ExecutionStatus.RUNNING for attempt in page.items
        )

    async def _renew_claim(self, claimed: ClaimedMessage, execution_id: str) -> None:
        """Prove that this attempt still owns the invocation, for another lease.

        Raises :class:`LeaseLostError` otherwise.
        """
        renew = getattr(self._scheduler.persistence, "renew_execution_lease", None)
        if renew is None:  # third-party backend predating record renewal
            return
        fence = claimed.lease.fence
        if not await renew(execution_id, fence=fence, lease_seconds=self._lease_seconds):
            raise _ClaimLostError(
                f"invocation {claimed.message.invocation_id} is no longer owned by {execution_id}"
            )

    async def _return_message(self, claimed: ClaimedMessage, *, delay: float | None = None) -> None:
        message = claimed.message
        try:
            await self._scheduler.queue.reject(
                message.id,
                queue=message.queue,
                requeue=True,
                delay=delay,
                **self._claim_argument(claimed),
            )
        except Exception as exc:
            logger.warning(
                "could not requeue message %s: %r (lease expiry will redeliver)", message.id, exc
            )

    def _claim_argument(self, claimed: ClaimedMessage) -> dict[str, ClaimedMessage]:
        """Backends that cannot check the claim may not take the argument."""
        fenced = getattr(self._scheduler.queue.capabilities(), "fenced_claims", False)
        return {"claim": claimed} if fenced else {}

    async def _hand_back(self, claimed: ClaimedMessage, execution_id: str) -> None:
        """Stop the local attempt, release the record, then requeue the message.

        The message goes last: while it is in flight nobody else can claim the
        invocation, so the record and the attempt are settled before a new
        owner appears. An attempt left RUNNING would later expire and pull the
        invocation away from that new owner.

        Without proof of ownership neither the record nor the message is
        touched, since both may belong to another worker by now. If the message
        is still ours, its lease expires and it is redelivered.
        """
        message = claimed.message
        try:
            await self._stop_attempt(execution_id)
        except Exception:
            logger.exception("could not cancel attempt %s while draining", execution_id)
        persistence = self._scheduler.persistence
        try:
            await self._transition_owned(
                claimed,
                execution_id,
                to_status=TaskState.QUEUED,
                expected_from=_FROM_EXECUTING,
            )
        except LeaseLostError:
            self._discard_stale(message.invocation_id)
            return
        except Exception:
            logger.warning(
                "could not release invocation %s; lease recovery will requeue it",
                message.invocation_id,
                exc_info=True,
            )
            return
        finally:
            self._heartbeat.untrack(execution_id)
        try:
            await persistence.complete_execution(
                execution_id,
                fence=claimed.lease.fence,
                status=ExecutionStatus.ABANDONED,
                error="worker stopped before the attempt finished",
                finished_at=utcnow(),
            )
        except Exception:
            logger.warning("could not mark attempt %s abandoned", execution_id, exc_info=True)
        await self._return_message(claimed)

    async def _stop_attempt(self, execution_id: str) -> None:
        executor = self._scheduler.executor
        abandon = getattr(executor, "abandon_execution", None)
        if abandon is None:  # custom executor with only the protocol methods
            await executor.cancel_execution(execution_id)
        elif not await abandon(execution_id, timeout=_ABANDON_TIMEOUT):
            logger.warning(
                "attempt %s ignored cancellation for %.0fs; requeueing its task anyway",
                execution_id,
                _ABANDON_TIMEOUT,
            )

    async def _final_guard_transitions(self) -> None:  # pragma: no cover - placeholder
        return

    # ------------------------------------------------------------------ #
    async def _finalize(
        self,
        claimed: ClaimedMessage,
        invocation: TaskInvocation,
        definition: Any,
        context: TaskContext,
        execution_id: str,
        outcome: ExecutionOutcome,
    ) -> None:
        if outcome.status == "succeeded":
            await self._complete_success(claimed, invocation, definition, context, execution_id, outcome)
        elif outcome.status == "cancelled":
            await self._complete_cancelled(claimed, invocation, definition, context, execution_id, outcome)
        elif outcome.status == "timeout":
            await self._complete_failed(
                claimed, invocation, definition, context, execution_id, outcome, timed_out=True
            )
        else:
            await self._complete_failed(
                claimed, invocation, definition, context, execution_id, outcome, timed_out=False
            )

    # -- terminal paths ------------------------------------------------------
    async def _complete_success(
        self,
        claimed: ClaimedMessage,
        invocation: TaskInvocation,
        definition: Any,
        context: TaskContext,
        execution_id: str,
        outcome: ExecutionOutcome,
    ) -> None:
        scheduler = self._scheduler
        persistence = scheduler.persistence
        finished_at = utcnow()
        updated = await self._transition_owned(
            claimed,
            execution_id,
            to_status=TaskState.SUCCEEDED,
            expected_from=_FROM_EXECUTING,
            finished_at=finished_at,
        )
        await self._save_result(invocation, "return", outcome.result, None, definition=definition)
        await persistence.complete_execution(
            execution_id,
            fence=claimed.lease.fence,
            status=ExecutionStatus.SUCCEEDED,
            duration=outcome.duration,
            result_ref=invocation.id,
            finished_at=finished_at,
        )
        await self._safe_ack(claimed)
        self.counts["succeeded"] += 1
        self._emit(
            TaskSucceeded(
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                worker_id=self._worker_id,
                duration=outcome.duration,
                attempt=updated.attempts,
            )
        )
        # Best-effort hooks run after the decisive steps.
        if len(scheduler.middlewares):
            await scheduler.middlewares.run_after_execution(context, definition, outcome.result)
        if invocation.workflow_id:
            await scheduler._advance_workflow(invocation.workflow_id)

    async def _complete_cancelled(
        self,
        claimed: ClaimedMessage,
        invocation: TaskInvocation,
        definition: Any,
        context: TaskContext,
        execution_id: str,
        outcome: ExecutionOutcome,
    ) -> None:
        scheduler = self._scheduler
        persistence = scheduler.persistence
        finished_at = utcnow()
        await self._transition_owned(
            claimed,
            execution_id,
            to_status=TaskState.CANCELLED,
            expected_from=_FROM_EXECUTING,
            finished_at=finished_at,
            last_error="cancelled",
        )
        await self._save_result(invocation, "cancelled", None, outcome.exception, definition=definition)
        await persistence.complete_execution(
            execution_id,
            fence=claimed.lease.fence,
            status=ExecutionStatus.FAILED,
            error="cancelled",
            exc_type=type(outcome.exception).__name__ if outcome.exception else "TaskCancelledError",
            duration=outcome.duration,
            finished_at=finished_at,
        )
        await self._safe_ack(claimed)
        self.counts["cancelled"] += 1
        self._emit(
            TaskCancelled(invocation_id=invocation.id, task_name=invocation.task_name)
        )
        if outcome.exception is not None and len(scheduler.middlewares):
            await scheduler.middlewares.run_on_failure(context, definition, outcome.exception)
        if invocation.workflow_id:
            await scheduler._advance_workflow(invocation.workflow_id)

    async def _complete_failed(
        self,
        claimed: ClaimedMessage,
        invocation: TaskInvocation,
        definition: Any,
        context: TaskContext,
        execution_id: str,
        outcome: ExecutionOutcome,
        *,
        timed_out: bool,
    ) -> None:
        scheduler = self._scheduler
        persistence = scheduler.persistence
        exc = outcome.exception or RuntimeError("unknown failure")
        attempt = invocation.attempts or 1

        if timed_out:
            self._emit(
                TaskTimedOut(
                    invocation_id=invocation.id,
                    task_name=invocation.task_name,
                    timeout=invocation.timeout,
                    worker_id=self._worker_id,
                )
            )
            if len(scheduler.middlewares):
                await scheduler.middlewares.run_on_timeout(context, definition)

        policy = _retry_policy(definition)
        will_retry = policy.should_retry(exc, attempt)

        # Poison-message detection (PRD 8.5 / REL-007): a run of consecutive
        # *identical* deterministic failures must not loop forever, no matter
        # what the retry policy says.
        poison_hit = False
        signature = _failure_signature(definition, exc, scheduler.config)
        prev_signature = (invocation.headers or {}).get(Headers.POISON_SIGNATURE)
        prev_count = int((invocation.headers or {}).get(Headers.POISON_COUNT, 0) or 0)
        if signature == prev_signature:
            poison_count = prev_count + 1
        else:
            poison_count = 1
        raw_threshold = getattr(definition, "poison_threshold", None)
        if raw_threshold is None:
            raw_threshold = getattr(scheduler.config, "poison_threshold_default", 5)
        threshold = int(raw_threshold)  # type: ignore[arg-type]
        if poison_count >= threshold and attempt < policy.max_attempts:
            poison_hit = True
            will_retry = False
            logger.warning(
                "invocation %s is a poison message: %d consecutive identical failures "
                "(>= threshold %d); stopping retries",
                invocation.id,
                poison_count,
                threshold,
            )

        changes: dict[str, Any] = {}
        headers = dict(invocation.headers or {})
        if will_retry:
            # Carry the poison markers on the record, so that consecutive
            # failures accumulate across attempts.
            headers[Headers.POISON_SIGNATURE] = signature
            headers[Headers.POISON_COUNT] = str(poison_count)
            if self._effects:
                changes["headers"] = headers
        # A final failure stays RUNNING until it is written with its dead letter.
        updated = await self._transition_owned(
            claimed,
            execution_id,
            to_status=TaskState.RETRYING if will_retry else TaskState.RUNNING,
            expected_from=_FROM_EXECUTING,
            last_error=f"{type(exc).__name__}: {exc}",
            finished_at=utcnow(),
            **changes,
        )

        if len(scheduler.middlewares):
            await scheduler.middlewares.run_on_failure(context, definition, exc)

        async def finish_execution() -> None:
            await persistence.complete_execution(
                execution_id,
                fence=claimed.lease.fence,
                status=ExecutionStatus.TIMED_OUT if timed_out else ExecutionStatus.FAILED,
                error=f"{type(exc).__name__}: {exc}",
                exc_type=type(exc).__name__,
                traceback=_traceback_of(exc),
                duration=outcome.duration,
                finished_at=utcnow(),
            )

        if will_retry:
            delay = policy.delay_for(attempt)
            self._emit(
                TaskRetried(
                    invocation_id=invocation.id,
                    task_name=invocation.task_name,
                    attempt=attempt,
                    delay=delay,
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            if len(scheduler.middlewares):
                await scheduler.middlewares.run_on_retry(context, definition, exc, delay)
            retry_message = self._build_retry_message(claimed, delay)
            # The hooks above may have outlasted the lease. The attempt finishes
            # only once its retry is submitted: until then, its lease tells
            # whether this worker died.
            await self._renew_claim(claimed, execution_id)
            await scheduler._submit_retry(
                updated.copy_with(headers=headers),
                retry_message,
                owner=ExecutionClaim(execution_id, claimed.lease.fence) if self._fenced else None,
                on_submitted=finish_execution,
            )
            await self._safe_ack(claimed)
            self.counts["retried"] += 1
            return

        # Exhausted (or poisoned): terminal FAILED / TIMED_OUT + dead letter.
        await self._transition_owned(
            claimed,
            execution_id,
            to_status=TaskState.TIMED_OUT if timed_out else TaskState.FAILED,
            expected_from=_FROM_RUNNING,
            finished_at=utcnow(),
            dead_letter=self._build_dead_letter(
                invocation,
                exc,
                attempt,
                classification="poison" if poison_hit else "exhausted",
            ),
        )
        await self._save_result(
            invocation, "timeout" if timed_out else "exception", None, exc, definition=definition
        )
        # Only now: a finished execution no longer proves ownership, and recovery
        # would not find an invocation whose execution is not running.
        await finish_execution()
        await self._safe_ack(claimed)
        self.counts["failed"] += 1
        self.counts["dead_lettered"] += 1
        if timed_out:
            self.counts["timed_out"] += 1
        if poison_hit:
            self.counts["poison"] = self.counts.get("poison", 0) + 1
        error_text = f"{type(exc).__name__}: {exc}"
        self._emit(
            TaskFailed(
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                error=error_text,
                exc_type=type(exc).__name__,
                attempts=attempt,
                worker_id=self._worker_id,
            )
        )
        self._emit(
            TaskDeadLettered(
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                error=error_text,
                attempts=attempt,
            )
        )
        if invocation.workflow_id:
            await scheduler._advance_workflow(invocation.workflow_id)

    def _build_dead_letter(
        self,
        invocation: TaskInvocation,
        exc: BaseException,
        attempt: int,
        *,
        classification: str,
    ) -> DeadLetterRecord:
        """Enriched dead-letter record: classification + payload snapshot."""
        import json as _json

        args_json = None
        kwargs_json = None
        try:
            args_json = _json.dumps(list(invocation.args), default=str)
            kwargs_json = _json.dumps(invocation.kwargs, default=str)
        except (TypeError, ValueError):
            pass  # unserializable payloads are simply not snapshotted
        return DeadLetterRecord(
            id=new_id("dlq"),
            invocation_id=invocation.id,
            task_name=invocation.task_name,
            queue=invocation.queue,
            error=f"{type(exc).__name__}: {exc}",
            exc_type=type(exc).__name__,
            attempts=attempt,
            created_at=utcnow(),
            classification=classification,
            args_json=args_json,
            kwargs_json=kwargs_json,
            tenant=invocation.tenant,
        )

    # ------------------------------------------------------------------ #
    async def _dead_letter_unknown_task(self, claimed: ClaimedMessage) -> None:
        message = claimed.message
        scheduler = self._scheduler
        error = f"task {message.task_name!r} is not registered on this worker"
        logger.error("%s (message %s)", error, message.id)
        invocation = await scheduler.persistence.get_invocation(message.invocation_id)
        if invocation is not None:
            updated = await self._transition(
                invocation.id,
                to_status=TaskState.FAILED,
                expected_from=frozenset({TaskState.PENDING, TaskState.QUEUED, TaskState.SCHEDULED}),
                last_error=error,
                finished_at=utcnow(),
                dead_letter=DeadLetterRecord(
                    id=new_id("dlq"),
                    invocation_id=invocation.id,
                    task_name=invocation.task_name,
                    queue=invocation.queue,
                    error=error,
                    exc_type="TaskNotFoundError",
                    attempts=1,
                    created_at=utcnow(),
                    classification="unknown_task",
                    tenant=invocation.tenant,
                ),
            )
            if updated is None:  # still running elsewhere, or already finished
                await self._settle_unclaimable(claimed)
                return
        await self._safe_ack(claimed)
        self.counts["failed"] += 1

    def _build_retry_message(self, claimed: ClaimedMessage, delay: float) -> TaskMessage:
        message = claimed.message
        return TaskMessage(
            id=new_id("msg"),
            invocation_id=message.invocation_id,
            task_name=message.task_name,
            queue=message.queue,
            priority=message.priority,
            attempt=message.attempt + 1,
            payload=message.payload,
            format=message.format,
            headers=dict(message.headers),
            ready_at=utcnow() + timedelta(seconds=delay),
            created_at=utcnow(),
        )

    async def _save_result(
        self,
        invocation: TaskInvocation,
        result_type: str,
        result: Any,
        exception: BaseException | None,
        *,
        definition: Any | None = None,
    ) -> None:
        scheduler = self._scheduler
        if definition is None:
            definition = scheduler.registry.get_or_none(invocation.task_name)
        serializer = scheduler.serializers.get(definition.serializer if definition else None)
        payload_value: Any = result
        if exception is not None:
            payload_value = {
                "error": str(exception),
                "exc_type": type(exception).__name__,
                "traceback": _traceback_of(exception),
            }
        try:
            payload = serializer.serialize(payload_value)
        except Exception as serialize_error:
            logger.error("result for %s could not be serialized: %r", invocation.id, serialize_error)
            payload = serializer.serialize(None)
        retention = definition.result_retention if definition else None
        expires = utcnow() + timedelta(seconds=retention) if retention else None
        await scheduler.results.save_result(
            ResultRecord(
                invocation_id=invocation.id,
                payload=payload,
                format=serializer.name,
                result_type=result_type,
                created_at=utcnow(),
                expires_at=expires,
            )
        )

    async def _safe_ack(self, claimed: ClaimedMessage) -> None:
        try:
            await self._scheduler.queue.acknowledge(
                claimed.message.id, queue=claimed.message.queue, **self._claim_argument(claimed)
            )
        except Exception as exc:
            logger.warning(
                "acknowledge failed for message %s: %r (lease expiry will redeliver)",
                claimed.message.id,
                exc,
            )

    def _build_context(
        self,
        invocation: TaskInvocation,
        execution_id: str,
        started_at: Any,
        timeout: float | None,
        definition: Any | None = None,
    ) -> TaskContext:
        base_logger = _task_logger
        adapter = logging.LoggerAdapter(
            base_logger,
            {
                "task": invocation.task_name,
                "invocation_id": invocation.id,
                "worker": self._worker_id,
                "queue": invocation.queue,
                "attempt": invocation.attempts,
            },
        )
        deadline = None
        if timeout is not None:
            deadline = datetime.fromtimestamp(time.time() + timeout, tz=UTC)
        checkpoint_accessor: CheckpointAccessor | None = None
        if definition is not None and getattr(definition, "checkpointing", False):
            manager = CheckpointManager(
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                store=self._scheduler.persistence,
            )
            checkpoint_accessor = CheckpointAccessor(manager)
        return TaskContext(
            task_id=invocation.id,
            task_name=invocation.task_name,
            invocation_id=invocation.id,
            execution_id=execution_id,
            attempt=invocation.attempts,
            queue=invocation.queue,
            worker_id=self._worker_id,
            scheduled_time=invocation.scheduled_at,
            started_time=started_at,
            deadline=deadline,
            correlation_id=invocation.correlation_id,
            parent_task_id=invocation.parent_task_id,
            workflow_id=invocation.workflow_id,
            tenant=invocation.tenant,
            logger=adapter,
            _cancel_event=asyncio.Event(),
            checkpoint=checkpoint_accessor,
        )

    # ------------------------------------------------------------------ #
    # Capability matching / deadlines / soft timeout / breakers
    # ------------------------------------------------------------------ #
    def _can_serve(self, definition: Any) -> bool:
        """Profile + resource capability check (EXE-001/EXE-005)."""
        profile = getattr(definition, "execution_profile", None)
        if profile is not None and self._profiles is not None and profile not in self._profiles:
            return False
        required = getattr(definition, "resources", None) or {}
        for name, amount in required.items():
            available = self._resources.get(name)
            if available is None or available < float(amount):
                return False
        return True

    def _queue_wait_expired(
        self, invocation: TaskInvocation, definition: Any
    ) -> tuple[bool, float]:
        budget = getattr(definition, "queue_wait_timeout", None)
        if budget is None or invocation.created_at is None:
            return False, 0.0
        waited = (datetime.now(tz=UTC) - invocation.created_at).total_seconds()
        return waited > budget, waited

    async def _expire_queue_wait(
        self,
        claimed: ClaimedMessage,
        invocation: TaskInvocation,
        definition: Any,
        waited: float,
    ) -> None:
        """Mark a queue-wait-deadline miss as TIMED_OUT (never executed)."""
        error = (
            f"queue wait deadline exceeded: waited {waited:.1f}s "
            f"> budget {definition.queue_wait_timeout}s"
        )
        updated = await self._transition(
            invocation.id,
            to_status=TaskState.TIMED_OUT,
            expected_from=_FROM_QUEUED,
            last_error=error,
            finished_at=utcnow(),
            worker_id=self._worker_id,
            dead_letter=DeadLetterRecord(
                id=new_id("dlq"),
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                queue=invocation.queue,
                error=error,
                exc_type="QueueWaitDeadlineExceeded",
                attempts=invocation.attempts,
                created_at=utcnow(),
                classification="queue_wait_timeout",
                tenant=invocation.tenant,
            ),
        )
        if updated is None:
            # Lost the race; the other delivery owns the outcome.
            await self._settle_unclaimable(claimed)
            return
        await self._safe_ack(claimed)
        self.counts["timed_out"] += 1
        self._emit(
            TaskTimedOut(
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                timeout=definition.queue_wait_timeout,
                worker_id=self._worker_id,
            )
        )

    def _start_soft_timeout_watch(
        self, invocation: TaskInvocation, definition: Any
    ) -> asyncio.Task[None] | None:
        soft = getattr(definition, "soft_timeout", None)
        if soft is None:
            return None

        async def _watch() -> None:
            await asyncio.sleep(soft)
            logger.warning(
                "invocation %s (%s) exceeded soft timeout %.1fs; still running",
                invocation.id,
                invocation.task_name,
                soft,
            )
            self._emit(
                TaskSoftTimedOut(
                    invocation_id=invocation.id,
                    task_name=invocation.task_name,
                    soft_timeout=soft,
                    worker_id=self._worker_id,
                )
            )

        return asyncio.create_task(_watch())

    async def _execute_with_breaker(
        self, definition: Any, invocation: TaskInvocation, context: TaskContext, timeout: float | None
    ) -> ExecutionOutcome:
        arguments_error = invocation.arguments_error
        if arguments_error is not None:
            # Never run a task with stand-in arguments. Failing the attempt lets
            # a retry reach a worker that can read them; it is not the task's
            # own failure, so it does not count for the circuit breaker.
            raise DeserializationError(f"cannot read the task arguments: {arguments_error}")
        breaker_spec = getattr(definition, "circuit_breaker", None)
        if breaker_spec is None:
            return await self._scheduler.executor.execute(
                definition, tuple(invocation.args), dict(invocation.kwargs), context, timeout=timeout
            )
        registry = getattr(self._scheduler, "circuit_breakers", None)
        if registry is None:
            from taskflow.reliability.circuit import CircuitBreakerRegistry

            registry = CircuitBreakerRegistry()
            self._scheduler.circuit_breakers = registry
        breaker = registry.get(
            breaker_spec.name,
            config=breaker_spec,
        )
        from taskflow.reliability.circuit import CircuitOpenError

        if not breaker.allow_attempt():
            raise CircuitOpenError(
                breaker.name, breaker.retry_after()
            )
        try:
            outcome = await self._scheduler.executor.execute(
                definition, tuple(invocation.args), dict(invocation.kwargs), context, timeout=timeout
            )
        except BaseException:
            breaker.record_failure()
            raise
        if outcome.status == "succeeded":
            breaker.record_success()
        else:
            breaker.record_failure()
        return outcome

    def _effective_timeout(self, invocation: TaskInvocation, definition: Any) -> float | None:
        if invocation.timeout is not None:
            return invocation.timeout
        return definition.timeout

    def _emit(self, event: Any) -> None:
        if self._scheduler.events is not None:
            self._scheduler.events.emit(event)


def _error_signature(exc: BaseException) -> str:
    """Stable signature of a failure: exception type + normalized message.

    Used for poison detection — the same error raised by deterministic bad
    input produces the same signature; a flaky error usually differs.
    """
    digest = hashlib.sha256(f"{type(exc).__name__}:{exc}".encode("utf-8", "replace")).hexdigest()
    return f"{type(exc).__name__}:{digest[:16]}"


# Poison signatures travel in message headers and persisted invocation
# markers; keep them small no matter what a custom signature returns.
_POISON_SIGNATURE_MAX_LENGTH = 64


def _bounded_signature(value: object) -> str:
    """Coerce a custom signature result into a bounded string.

    Non-string values are coerced with ``str`` (a broken ``__str__`` yields a
    placeholder instead of masking the task failure) and long values are
    hashed so headers and persisted markers stay small.
    """
    try:
        text = value if isinstance(value, str) else str(value)
    except Exception:  # a broken __str__ must not hide the failure
        text = f"<unprintable {type(value).__name__}>"
    if len(text) <= _POISON_SIGNATURE_MAX_LENGTH:
        return text
    digest = hashlib.sha256(text.encode("utf-8", "replace")).hexdigest()
    return f"sha256:{digest[:32]}"


def _failure_signature(definition: Any, exc: BaseException, config: Any) -> str:
    """Resolve the poison-detection signature for *exc*.

    Precedence: task-level ``poison_signature``, scheduler-level
    ``poison_signature_default``, then the built-in type + message signature.
    A custom signature that raises falls back to the built-in one so poison
    bookkeeping can never mask the original task failure.
    """
    custom = getattr(definition, "poison_signature", None)
    if custom is None:
        custom = getattr(config, "poison_signature_default", None)
    if custom is None:
        return _error_signature(exc)
    try:
        return _bounded_signature(custom(exc))
    except Exception:  # signature errors must not hide the failure
        logger.warning(
            "custom poison_signature for task %s raised; using the default signature",
            getattr(definition, "name", "?"),
            exc_info=True,
        )
        return _error_signature(exc)


def _retry_policy(definition: Any) -> RetryPolicy:
    return RetryPolicy(
        max_attempts=max(1, (definition.retries or 0) + 1),
        backoff=definition.retry_backoff,
        initial_delay=definition.retry_initial_delay,
        max_delay=definition.retry_max_delay,
        jitter=definition.retry_jitter,
        retry_on=definition.retry_on,
        non_retryable_on=definition.non_retryable_on,
        predicate=definition.retry_predicate,
    )


def _traceback_of(exc: BaseException) -> str:
    import traceback

    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


def _version() -> str:
    try:
        from taskflow import __version__

        return __version__
    except Exception:  # pragma: no cover
        return "0.0.0"


