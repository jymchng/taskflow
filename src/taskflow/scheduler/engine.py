"""The scheduling engine: evaluates schedules and drives due fires.

The engine is a periodic loop (``tick``):

1. renew optional leadership, claim due schedules (atomic per schedule);
2. resolve each schedule's fires with its misfire policy and dispatch them;
3. advance schedule state and release claims;
4. drain the transactional outbox (when the persistence backend supports it);
5. periodically: recover expired queue leases, requeue lost claims, mark lost
   workers, run backend cleanup.

A due-schedule min-heap index (SCH-011) fronts step 1: the engine mirrors the
persisted ``next_run_at`` of active schedules and skips the due-scan claim
entirely while the earliest entry is in the future. The index is never
authoritative: the polled claim stays the correctness layer, and the index is
rebuilt from storage when the heap disagrees with what the claim returned (or
periodically, to pick up changes made by other processes).

Every tick is failure-isolated: an exception in one schedule or subsystem is
logged and the loop continues. Multiple engine instances may run concurrently
against shared storage without duplicate dispatches (see coordinator.py).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import heapq
import logging
import random
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

from taskflow._utils import new_id, to_utc, utcnow
from taskflow.clock import Clock
from taskflow.core.invocation import TaskInvocation
from taskflow.core.messages import Headers, TaskMessage
from taskflow.core.states import ScheduleStatus, TaskState
from taskflow.events.events import ScheduleFired, WorkerLost
from taskflow.exceptions import TaskflowError
from taskflow.persistence.protocols import InvocationFilter
from taskflow.scheduler.event_trigger import event_type_matches
from taskflow.scheduler.misfires import MisfirePolicy, resolve_misfires
from taskflow.scheduler.trigger_cache import TriggerCache

logger = logging.getLogger("taskflow.engine")

__all__ = ["SchedulerEngine"]

# Invocation statuses that count as "an execution is active" for overlap policies.
_OVERLAP_ACTIVE = frozenset({
    TaskState.PENDING,
    TaskState.SCHEDULED,
    TaskState.QUEUED,
    TaskState.CLAIMED,
    TaskState.RUNNING,
    TaskState.RETRYING,
})

# Page size when the due index is built from the persistence layer.
_DUE_INDEX_PAGE = 500

# How often finished tasks are looked through for ``retention_days``, how many are
# examined per backend call, and the pause between two calls, in seconds.
_RETENTION_INTERVAL = 3600.0
_RETENTION_BATCH = 200
_RETENTION_PAUSE = 0.05

# How often a claim is released anew when edits keep changing its schedule.
_RELEASE_ATTEMPTS = 5

# Attempts to count one event's run. Losing one means another event was counted
# or the schedule was edited, so running out means the backend is broken.
_COUNT_ATTEMPTS = 100

# How long one event may hold its schedule's lock: ample for a slow store, since
# a second run can start once it expires. Others wait longer than that, so a
# lock left by a crashed process delays them but does not drop their events.
_EVENT_LOCK_SECONDS = 30.0
_EVENT_LOCK_WAIT_SECONDS = 2 * _EVENT_LOCK_SECONDS


class SchedulerEngine:
    """Periodic schedule evaluation loop."""

    def __init__(
        self,
        *,
        persistence: Any,
        queue: Any,
        dispatcher: Any,
        coordinator: Any,
        submit: Callable[[TaskInvocation, TaskMessage], Awaitable[None]],
        events: Any | None = None,
        clock: Clock | None = None,
        cancel: Callable[[str], Awaitable[bool]] | None = None,
        recover_workflows: Callable[[], Awaitable[None]] | None = None,
        tick_interval: float = 1.0,
        misfire_grace_seconds: float = 60.0,
        catchup_limit: int = 50,
        claim_limit: int = 100,
        queue_recovery_interval: float = 5.0,
        cleanup_interval: float = 60.0,
        worker_heartbeat_timeout: float = 120.0,
        event_schedule_refresh_interval: float = 5.0,
        due_index_refresh_interval: float = 5.0,
        default_misfire_policy: MisfirePolicy | str = MisfirePolicy.FIRE_ONCE,
        results: Any | None = None,
        retention_days: float | None = None,
    ) -> None:
        if tick_interval <= 0:
            raise ValueError("tick_interval must be positive")
        if claim_limit <= 0:
            raise ValueError("claim_limit must be positive")
        if due_index_refresh_interval <= 0:
            raise ValueError("due_index_refresh_interval must be positive")
        self._persistence = persistence
        self._queue = queue
        self._dispatcher = dispatcher
        self._coordinator = coordinator
        self._submit = submit
        self._events = events
        self._clock = clock
        self._cancel = cancel
        self._recover_workflows = recover_workflows
        self._tick_interval = tick_interval
        self._grace = misfire_grace_seconds
        self._catchup_limit = catchup_limit
        self._claim_limit = claim_limit
        self._queue_recovery_interval = queue_recovery_interval
        self._cleanup_interval = cleanup_interval
        self._heartbeat_timeout = worker_heartbeat_timeout
        self._event_refresh_interval = event_schedule_refresh_interval
        self._due_refresh_interval = due_index_refresh_interval
        self._default_policy = MisfirePolicy(default_misfire_policy)
        self._results = results
        self._retention_days = retention_days
        self._task: asyncio.Task[None] | None = None
        self._retention_task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        # Due-schedule index (SCH-011): a min-heap of (due epoch, schedule id)
        # mirroring persisted ACTIVE schedules. _due_times is the live view;
        # heap entries not matching it are stale and popped lazily. The index
        # is an optimization only - claim_due remains authoritative.
        self._due_heap: list[tuple[float, str]] = []
        self._due_times: dict[str, float] = {}
        self._due_built = False
        self._due_stale = False
        self._due_next_claim = 0.0
        # Trigger objects are pure per spec: sharing them across ticks and
        # schedules avoids re-parsing cron expressions on every dispatch.
        self._triggers = TriggerCache()
        self._policy_cache: dict[str, MisfirePolicy] = {}
        # Event-driven schedules cache (SCH/PRD 4.1 EventTrigger).
        self._event_schedules: dict[str, tuple[str, Any]] = {}  # id -> (event_type, record)
        self._last_event_refresh = 0.0
        # observability counters
        self.ticks = 0
        self.ticks_failed = 0
        self.fires_dispatched = 0
        self.schedules_processed = 0
        self.due_schedules = 0
        self.late_fires = 0
        self.leases_recovered = 0
        self.lost_workers_detected = 0
        self.misfires = 0
        self.overlap_deferrals = 0
        self.overlap_skips = 0
        self.stale_revisions = 0
        # Due-index effectiveness (SCH-011): rebuilds and skipped claim scans.
        self.due_index_rebuilds = 0
        self.due_claims_skipped = 0
        # Why fires were skipped (misfire:<policy>, overlap:<policy>, ...).
        self.skipped_by_reason: Counter[str] = Counter()
        # Late dispatches grouped by the misfire policy that resolved them.
        self.late_by_policy: Counter[str] = Counter()
        # Per-tick timing (monotonic clock, milliseconds in the snapshot).
        self.last_tick_duration = 0.0
        self.tick_duration_total = 0.0
        self.tick_duration_max = 0.0
        self.last_tick_at: datetime | None = None
        self.last_tick_due = 0
        self.last_tick_dispatched = 0
        self.last_tick_skipped = 0
        self.last_tick_deferred = 0
        self.last_tick_stale = 0

    # ------------------------------------------------------------------ #
    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="taskflow-scheduler-engine")
        if self._retention_days is not None:
            self._retention_task = asyncio.create_task(
                self._run_retention(), name="taskflow-scheduler-retention"
            )

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(asyncio.shield(self._task), timeout=10.0)
            self._task = None
        if self._retention_task is not None:
            # It ends between two batches; one that hangs is cancelled.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._retention_task, timeout=10.0)
            self._retention_task = None
        with contextlib.suppress(Exception):
            await self._coordinator.shutdown()

    # ------------------------------------------------------------------ #
    async def tick_once(self, now: datetime | None = None) -> None:
        """Run one tick's hot path: leadership, due schedules, outbox drain.

        No sleeping and no interval-gated maintenance; the periodic loop calls
        this every iteration and handles recovery/cleanup/event refresh around
        it. Exposed so benchmarks and tests can drive single ticks
        deterministically with an injected clock.

        Every tick is timed and folded into the introspection counters; one
        structured log line records its duration and dispatch outcome (idle
        ticks log at DEBUG, ticks that did something at INFO).
        """
        started = time.perf_counter()
        due_before = self.due_schedules
        dispatched_before = self.fires_dispatched
        skipped_before = sum(self.skipped_by_reason.values())
        deferred_before = self.overlap_deferrals
        stale_before = self.stale_revisions
        failed = False
        try:
            if now is None:
                now = await self._now()
            self.last_tick_at = now
            leading = await self._coordinator.renew_leadership(now)
            if leading:
                await self._process_schedules(now)
            await self._dispatcher.drain_outbox()
        except BaseException:
            failed = True
            raise
        finally:
            self._record_tick(
                time.perf_counter() - started,
                failed=failed,
                due=self.due_schedules - due_before,
                dispatched=self.fires_dispatched - dispatched_before,
                skipped=sum(self.skipped_by_reason.values()) - skipped_before,
                deferred=self.overlap_deferrals - deferred_before,
                stale=self.stale_revisions - stale_before,
            )

    def _record_tick(
        self,
        duration: float,
        *,
        failed: bool,
        due: int,
        dispatched: int,
        skipped: int,
        deferred: int,
        stale: int,
    ) -> None:
        """Fold one tick's outcome into the counters and emit one log line."""
        self.ticks += 1
        if failed:
            self.ticks_failed += 1
        self.last_tick_duration = duration
        self.tick_duration_total += duration
        self.tick_duration_max = max(self.tick_duration_max, duration)
        self.last_tick_due = due
        self.last_tick_dispatched = dispatched
        self.last_tick_skipped = skipped
        self.last_tick_deferred = deferred
        self.last_tick_stale = stale
        if failed:
            outcome = "error"
        elif dispatched:
            outcome = "dispatched"
        elif deferred:
            outcome = "deferred"
        elif skipped or stale:
            outcome = "skipped"
        else:
            outcome = "idle"
        logger.log(
            logging.DEBUG if outcome == "idle" else logging.INFO,
            "scheduler tick #%d %s duration_ms=%.3f due=%d dispatched=%d "
            "skipped=%d deferred=%d stale=%d",
            self.ticks,
            outcome,
            duration * 1000.0,
            due,
            dispatched,
            skipped,
            deferred,
            stale,
            extra={
                "scheduler_tick": {
                    "tick": self.ticks,
                    "outcome": outcome,
                    "duration_ms": round(duration * 1000.0, 3),
                    "due": due,
                    "dispatched": dispatched,
                    "skipped": skipped,
                    "deferred": deferred,
                    "stale": stale,
                    "failed": failed,
                }
            },
        )

    def snapshot(self) -> dict[str, Any]:
        """Machine-readable introspection: counters, skip reasons and timing."""
        average = self.tick_duration_total / self.ticks if self.ticks else 0.0
        return {
            "ticks": self.ticks,
            "ticks_failed": self.ticks_failed,
            "due_schedules": self.due_schedules,
            "fires_dispatched": self.fires_dispatched,
            "schedules_processed": self.schedules_processed,
            "late_fires": self.late_fires,
            "misfires": self.misfires,
            "overlap_deferrals": self.overlap_deferrals,
            "overlap_skips": self.overlap_skips,
            "stale_revisions": self.stale_revisions,
            "due_index_rebuilds": self.due_index_rebuilds,
            "due_claims_skipped": self.due_claims_skipped,
            "leases_recovered": self.leases_recovered,
            "lost_workers_detected": self.lost_workers_detected,
            "skipped_by_reason": dict(self.skipped_by_reason),
            "late_by_policy": dict(self.late_by_policy),
            "tick_timing_ms": {
                "last": round(self.last_tick_duration * 1000.0, 3),
                "avg": round(average * 1000.0, 3),
                "max": round(self.tick_duration_max * 1000.0, 3),
            },
            "last_tick": {
                "at": self.last_tick_at.isoformat() if self.last_tick_at else None,
                "duration_ms": round(self.last_tick_duration * 1000.0, 3),
                "due": self.last_tick_due,
                "dispatched": self.last_tick_dispatched,
                "skipped": self.last_tick_skipped,
                "deferred": self.last_tick_deferred,
                "stale": self.last_tick_stale,
            },
        }

    async def _run(self) -> None:
        last_queue_recovery = 0.0
        last_cleanup = 0.0
        while not self._stop.is_set():
            try:
                now = await self._now()
                await self.tick_once(now)

                now_monotonic = time.monotonic()
                if now_monotonic - last_queue_recovery >= self._queue_recovery_interval:
                    last_queue_recovery = now_monotonic
                    await self._recover_delivery_state(now)
                if now_monotonic - last_cleanup >= self._cleanup_interval:
                    last_cleanup = now_monotonic
                    await self._run_cleanup(now)
                if now_monotonic - self._last_event_refresh >= self._event_refresh_interval:
                    self._last_event_refresh = now_monotonic
                    await self._refresh_event_schedules()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("scheduler engine tick failed; continuing")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self._tick_interval)

    async def _now(self) -> datetime:
        """Clock authority: injected clock wins; otherwise the backend clock."""
        if self._clock is not None:
            return self._clock.now()
        return await self._persistence.now()

    async def _process_schedules(self, now: datetime) -> None:
        await self._ensure_due_index()
        head = self._due_peek()
        now_epoch = to_utc(now).timestamp()
        if (
            head is not None
            and head[0] > now_epoch
            and time.monotonic() < self._due_next_claim
        ):
            # SCH-011 fast path: the earliest known fire is in the future, so
            # there is nothing to claim. A periodic authoritative claim still
            # reconciles schedules changed by other processes.
            self.due_claims_skipped += 1
            return
        head_due = head is not None and head[0] <= now_epoch
        claimed = await self._coordinator.claim_due(now, limit=self._claim_limit)
        self.due_schedules += len(claimed)
        drift = self._reconcile_claims(claimed)
        for schedule in claimed:
            try:
                await self._fire_schedule(schedule, now)
                self.schedules_processed += 1
            except Exception:
                # Keep the schedule hot: the claim lease expires and the next
                # claim retries it.
                self._due_push(schedule.id, schedule.next_run_at)
                logger.exception(
                    "failed to process schedule %s (%s); claim will expire and retry",
                    schedule.id,
                    schedule.task_name,
                )
        if drift or self._due_stale:
            await self._rebuild_due_index()
        elif head_due and not claimed and head is not None:
            # The earliest entry was due but the store had nothing claimable
            # (locked by another engine, paused, deleted, ...). Drop it; the
            # periodic authoritative claim re-discovers it if it is still due.
            self._due_remove(head[1])
        self._due_next_claim = time.monotonic() + self._due_refresh_interval

    # -- due-schedule index (SCH-011) -------------------------------------- #
    async def _ensure_due_index(self) -> None:
        """Build the due index from persisted schedules on first use."""
        if not self._due_built:
            await self._rebuild_due_index()

    async def _rebuild_due_index(self) -> None:
        """Reload the due index from the persistence layer.

        Runs lazily on first use and whenever the heap disagrees with the
        authoritative claim (another engine advanced a schedule, a schedule was
        paused/deleted externally, a release was rejected as stale, ...).
        """
        heap: list[tuple[float, str]] = []
        times: dict[str, float] = {}
        offset = 0
        while True:
            page = await self._persistence.list_schedules(
                status=ScheduleStatus.ACTIVE, limit=_DUE_INDEX_PAGE, offset=offset
            )
            for record in page.items:
                if record.next_run_at is not None:
                    due = to_utc(record.next_run_at).timestamp()
                    times[record.id] = due
                    heap.append((due, record.id))
            offset += len(page.items)
            if not page.items or offset >= page.total:
                break
        heapq.heapify(heap)
        self._due_heap = heap
        self._due_times = times
        self._due_built = True
        self._due_stale = False
        self._due_next_claim = time.monotonic() + self._due_refresh_interval
        self.due_index_rebuilds += 1

    def _due_push(self, schedule_id: str, next_run_at: datetime | None) -> None:
        """Mirror one schedule's due time (``None`` removes it)."""
        if next_run_at is None:
            self._due_times.pop(schedule_id, None)
            return
        due = to_utc(next_run_at).timestamp()
        self._due_times[schedule_id] = due
        heapq.heappush(self._due_heap, (due, schedule_id))

    def _due_remove(self, schedule_id: str) -> None:
        self._due_times.pop(schedule_id, None)

    def _due_peek(self) -> tuple[float, str] | None:
        """Earliest live entry, discarding stale heap entries on the way."""
        heap = self._due_heap
        while heap:
            due, schedule_id = heap[0]
            if self._due_times.get(schedule_id) == due:
                return due, schedule_id
            heapq.heappop(heap)
        return None

    def _reconcile_claims(self, claimed: list[Any]) -> bool:
        """Compare claimed schedules with the heap; ``True`` means drift."""
        drift = False
        for schedule in claimed:
            expected = self._due_times.pop(schedule.id, None)
            actual = (
                to_utc(schedule.next_run_at).timestamp()
                if schedule.next_run_at is not None
                else None
            )
            if expected != actual:
                drift = True
        return drift

    def _due_advance(
        self, schedule_id: str, next_run_at: datetime | None, *, completed: bool = False
    ) -> None:
        if completed or next_run_at is None:
            self._due_remove(schedule_id)
        else:
            self._due_push(schedule_id, next_run_at)

    def note_schedule_saved(self, record: Any) -> None:
        """Mirror a persisted create/update/resume into the due index."""
        if not self._due_built:
            return
        if record.status is ScheduleStatus.ACTIVE and record.next_run_at is not None:
            self._due_push(record.id, record.next_run_at)
        else:
            self._due_remove(record.id)

    def note_schedule_removed(self, schedule_id: str) -> None:
        """Mirror a persisted pause/disable/complete/delete into the index."""
        if self._due_built:
            self._due_remove(schedule_id)

    async def _fire_schedule(self, schedule: Any, now: datetime) -> None:
        trigger = self._triggers.get(schedule.trigger, schedule.timezone)
        anchor = schedule.start_at or schedule.created_at or now
        anchor_utc = to_utc(anchor)
        policy = self._misfire_policy(schedule.misfire_policy or self._default_policy.value)
        decision = resolve_misfires(
            trigger,
            last_run=schedule.last_run_at,
            now=now,
            grace_seconds=self._grace,
            policy=policy,
            catchup_limit=self._catchup_limit,
            anchor=anchor_utc,
            first_due=schedule.next_run_at,
            end_at=schedule.end_at,
        )
        claimed_revision = schedule.revision

        fires = decision.fire_times
        if schedule.max_runs is not None:
            # Like the catch-up limit, this keeps the latest fires.
            remaining = max(0, schedule.max_runs - schedule.run_count)
            fires = fires[-remaining:] if remaining else []
        # Overlap policies (PRD 4.6): consult active executions of this
        # schedule before dispatching.
        if fires and schedule.overlap_policy not in (None, "", "allow"):
            action = await self._resolve_overlap(schedule, policy_value=schedule.overlap_policy)
            if action == "defer":
                # Re-claim next tick without advancing: the due fire stays due.
                await self._coordinator.release(
                    schedule.id,
                    next_run_at=schedule.next_run_at or now,
                    run_count=schedule.run_count,
                    last_run_at=schedule.last_run_at or now,
                )
                self._due_push(schedule.id, schedule.next_run_at or now)
                self.overlap_deferrals += 1
                self.skipped_by_reason[f"overlap_defer:{schedule.overlap_policy}"] += 1
                return
            if action == "skip":
                next_run, released = await self._release_advanced(
                    schedule, trigger, decision, fires, anchor_utc,
                    claimed_revision, now, completed=None,
                )
                if released:
                    self._due_advance(schedule.id, next_run)
                else:
                    self._due_remove(schedule.id)
                    self._due_stale = True
                self.overlap_skips += 1
                self.skipped_by_reason[f"overlap:{schedule.overlap_policy}"] += 1
                return

        if fires:
            last_fire: datetime | None = max(to_utc(f) for f in fires)
        else:
            last_fire = schedule.last_run_at
        existing_invocation = None
        pre_created_id = (schedule.options or {}).get("invocation_id")
        if pre_created_id:
            existing_invocation = await self._persistence.get_invocation(pre_created_id)
            if existing_invocation is not None and existing_invocation.status not in (
                TaskState.SCHEDULED,
                TaskState.QUEUED,
            ):
                # Already picked up or cancelled (e.g. the engine crashed after
                # dispatching and the schedule was re-claimed): never restart it.
                fires = []
        for index, fire_time in enumerate(fires):
            invocation, message = await self._build_fire(schedule, fire_time, existing_invocation)
            try:
                await self._submit(invocation, message)
            except Exception:
                if index:
                    await self._keep_progress(schedule, fires, index)
                raise
            self.fires_dispatched += 1
            if to_utc(fire_time) < now:
                self.late_fires += 1
                self.late_by_policy[policy.value] += 1
            if self._events is not None:
                self._events.emit(
                    ScheduleFired(
                        schedule_id=schedule.id,
                        task_name=schedule.task_name,
                        fire_time=fire_time,
                        invocation_id=invocation.id,
                    )
                )

        run_count = schedule.run_count + len(fires)
        next_run = decision.next_after
        if next_run is None and decision.error is None:
            next_run = trigger.next_fire_time(after=now, anchor=anchor_utc, last_fire=last_fire)
        # Without a computable next run it can neither go on nor count as completed.
        stuck_at = now if decision.error is not None else None
        status = _status_after(schedule, run_count, next_run, stuck_at=stuck_at)
        if status is ScheduleStatus.PAUSED:
            logger.error(
                "schedule %s is paused: its next run cannot be computed. "
                "Change its trigger, or resume it later",
                schedule.id,
                exc_info=decision.error,
            )

        released = await self._coordinator.release(
            schedule.id,
            next_run_at=next_run or (last_fire if stuck_at and last_fire else now),
            run_count=run_count,
            last_run_at=last_fire or now,
            status=status,
            expected_revision=claimed_revision,
        )
        if not released:
            settled = await self._release_edited(
                schedule, len(fires), last_fire or now, next_run, stuck_at=stuck_at
            )
            if settled is not None:
                released = True
                next_run, status = settled
        if not released:
            # The schedule changed while we processed it (pause/delete/…):
            # our advancement is stale and was discarded by the backend (SCH-005).
            self.stale_revisions += 1
            self.skipped_by_reason["stale_revision"] += 1
            self._due_remove(schedule.id)
            self._due_stale = True
            logger.info(
                "schedule %s changed during processing; discarded stale advancement",
                schedule.id,
            )
        else:
            self._due_advance(
                schedule.id, next_run, completed=status is ScheduleStatus.COMPLETED
            )
            if (
                status is ScheduleStatus.COMPLETED
                and not fires
                and existing_invocation is not None
                and existing_invocation.status is TaskState.SCHEDULED
                and self._cancel is not None
            ):
                # The misfire policy dropped the only fire: settle the
                # pre-created invocation so its handle does not wait forever.
                await self._cancel(existing_invocation.id)
        if decision.skipped_count:
            self.misfires += decision.skipped_count
            self.skipped_by_reason[f"misfire:{policy.value}"] += decision.skipped_count
            logger.info(
                "schedule %s skipped %d missed fire(s) (policy=%s)",
                schedule.id,
                decision.skipped_count,
                policy.value,
            )

    async def _release_edited(
        self, schedule: Any, fired: int, last_run_at: datetime, next_run: datetime | None,
        *, stuck_at: datetime | None = None,
    ) -> tuple[datetime | None, ScheduleStatus | None] | None:
        """Add our progress to a schedule that was edited while it fired.

        A changed ``@schedule()`` declaration keeps our claim. Without a release
        the schedule would stand still until the claim expires and then repeat
        the fires just dispatched. Returns the next fire and new status, or
        ``None`` when the schedule is no longer active or no longer ours.
        """
        for _ in range(_RELEASE_ATTEMPTS):
            current = await self._persistence.get_schedule(schedule.id)
            if current is None or current.status is not ScheduleStatus.ACTIVE:
                return None
            # An edit of the timing already computed the next fire.
            same_timing = _same_timing(current, schedule)
            upcoming = next_run if same_timing else current.next_run_at
            run_count = current.run_count + fired
            status = _status_after(
                current, run_count, upcoming, stuck_at=stuck_at if same_timing else None
            )
            if await self._coordinator.release(
                schedule.id,
                next_run_at=upcoming or last_run_at,
                run_count=run_count,
                last_run_at=last_run_at,
                status=status,
                expected_revision=current.revision,
            ):
                return upcoming, status
        return None

    async def _keep_progress(self, schedule: Any, fires: list[datetime], done: int) -> None:
        """Release a partly dispatched backlog so a retry skips its first *done* fires."""
        try:
            await self._coordinator.release(
                schedule.id,
                next_run_at=to_utc(fires[done]),
                run_count=schedule.run_count + done,
                last_run_at=to_utc(fires[done - 1]),
                expected_revision=schedule.revision,
            )
        except Exception:
            logger.exception("could not save the catch-up progress of schedule %s", schedule.id)

    def _misfire_policy(self, value: str) -> MisfirePolicy:
        """Intern ``MisfirePolicy`` members (construction also validates)."""
        policy = self._policy_cache.get(value)
        if policy is None:
            policy = MisfirePolicy(value)
            self._policy_cache[value] = policy
        return policy

    async def _release_advanced(
        self, schedule: Any, trigger: Any, decision: Any, fires: list, anchor_utc: Any,
        claimed_revision: int, now: datetime, completed: Any,
    ) -> tuple[datetime | None, bool]:
        """Release the claim advancing the schedule WITHOUT dispatching fires."""
        fires_last = max((to_utc(f) for f in fires), default=None)
        next_run = decision.next_after or trigger.next_fire_time(
            after=now, anchor=anchor_utc, last_fire=fires_last
        )
        released = await self._coordinator.release(
            schedule.id,
            next_run_at=next_run or now,
            run_count=schedule.run_count + len(fires),
            last_run_at=fires_last or schedule.last_run_at or now,
            status=completed,
            expected_revision=claimed_revision,
        )
        return next_run, released

    async def _resolve_overlap(self, schedule: Any, *, policy_value: str) -> str:
        """Decide how an overlap-policy-constrained fire should proceed.

        Returns "dispatch" | "defer" | "skip".
        """
        # Active runs only: a schedule's finished ones grow without limit.
        page = await self._persistence.list_invocations(
            InvocationFilter(schedule_id=schedule.id, statuses=tuple(_OVERLAP_ACTIVE)), limit=50
        )
        active = [inv for inv in page.items if inv.status in _OVERLAP_ACTIVE]
        policy = (policy_value or "allow").lower()
        if not active:
            return "dispatch"
        if policy == "forbid":
            return "skip"
        if policy == "queue":
            return "defer"
        if policy == "coalesce":
            # The pending occurrence merges into the active execution: no new
            # dispatch now (misfire policies batch several missed fires).
            return "skip"
        if policy == "replace":
            for inv in active:
                if self._cancel is not None:
                    with contextlib.suppress(Exception):
                        await self._cancel(inv.id)
            return "dispatch"
        logger.warning("unknown overlap policy %r for schedule %s; treating as allow", policy_value, schedule.id)
        return "dispatch"

    async def _refresh_event_schedules(self) -> None:
        """Refresh the cache of event-triggered schedules (they are never
        time-claimed; the event stream drives them)."""
        size = _DUE_INDEX_PAGE
        page = await self._persistence.list_schedules(status=ScheduleStatus.ACTIVE, limit=size)
        if page.total > size:
            # Without a due time they are listed last, so many timed schedules need
            # not be read. A schedule with a due time among the last ones shows that
            # none is missing. The larger limit allows for ones saved meanwhile.
            total = page.total
            page = await self._persistence.list_schedules(
                status=ScheduleStatus.ACTIVE, limit=2 * size, offset=total - size
            )
            if all(record.next_run_at is None for record in page.items):
                # One read, not further pages: these have no order among themselves.
                page = await self._persistence.list_schedules(
                    status=ScheduleStatus.ACTIVE, limit=total + size
                )
        found: dict[str, tuple[str, Any]] = {}
        for record in page.items:
            if (record.trigger or {}).get("type") == "event":
                event_type = str(record.trigger.get("event_type", ""))
                if event_type:
                    found[record.id] = (event_type, record)
        self._event_schedules = found

    async def handle_application_event(self, event_type: str) -> int:
        """Fire event-triggered schedules matching *event_type*.

        Called by the application event engine; returns the number of
        schedules fired. Runs synchronously with respect to the caller's
        event dispatch (schedules follow their overlap/misfire settings).
        """
        fired = 0
        for schedule_id, (pattern, record) in list(self._event_schedules.items()):
            if not event_type_matches(pattern, event_type):
                continue
            try:
                async with self._event_lock(record):
                    fired += await self._fire_event_schedule(schedule_id)
            except Exception:
                logger.exception("event-triggered schedule %s failed to fire", schedule_id)
        return fired

    @contextlib.asynccontextmanager
    async def _event_lock(self, schedule: Any) -> AsyncIterator[None]:
        """Handle one event at a time when the overlap policy looks for active runs.

        A timed fire has its claim for this: without it, simultaneous events
        would all find no active run.
        """
        coordination = getattr(self._coordinator, "_coordination", None)
        if coordination is None or schedule.overlap_policy in (None, "", "allow"):
            yield
            return
        key = f"taskflow:schedule:{schedule.id}:event"
        owner = new_id("evt")
        deadline = time.monotonic() + _EVENT_LOCK_WAIT_SECONDS
        attempt = 0
        while True:
            token = await coordination.acquire_lock(
                key, owner=owner, ttl=_EVENT_LOCK_SECONDS, now=await self._now()
            )
            if token is not None:
                break
            if time.monotonic() > deadline:
                raise TaskflowError(f"schedule {schedule.id} is still locked by other events")
            await _back_off(attempt)
            attempt += 1
        try:
            yield
        finally:
            try:
                await coordination.release_lock(key, owner=owner, fence=token.fence)
            except Exception:
                logger.warning("the event lock of schedule %s was not released", schedule.id)

    async def _fire_event_schedule(self, schedule_id: str) -> bool:
        """Dispatch one run for an event; ``False`` when the schedule is not to fire.

        No claim orders simultaneous events, so each run is counted before it is
        dispatched: ``max_runs`` is never exceeded, and a run whose dispatch
        fails stays counted.
        """
        schedule = await self._count_event_run(schedule_id)
        if schedule is None:
            return False
        fire_time = schedule.last_run_at
        invocation, message = await self._build_fire(schedule, fire_time, None)
        await self._submit(invocation, message)
        self.fires_dispatched += 1
        if self._events is not None:
            self._events.emit(
                ScheduleFired(
                    schedule_id=schedule.id,
                    task_name=schedule.task_name,
                    fire_time=fire_time,
                    invocation_id=invocation.id,
                )
            )
        return True

    async def _count_event_run(self, schedule_id: str) -> Any | None:
        """Add a run to an active event schedule; ``None`` when it may not run.

        Also completes the schedule when it reaches its last run or is past it.
        """
        for attempt in range(_COUNT_ATTEMPTS):
            now = await self._now()
            stored = await self._persistence.get_schedule(schedule_id)
            revision = stored.revision if stored is not None else 0
            if stored is None or stored.status is not ScheduleStatus.ACTIVE:
                return None
            if stored.start_at is not None and now < to_utc(stored.start_at):
                return None
            limit = stored.max_runs
            counted = dataclasses.replace(stored)  # the memory backend returns its own record
            ended = stored.end_at is not None and now > to_utc(stored.end_at)
            may_run = not ended and (limit is None or stored.run_count < limit)
            if may_run and stored.overlap_policy not in (None, "", "allow"):
                action = await self._resolve_overlap(stored, policy_value=stored.overlap_policy)
                if action == "skip":
                    self.overlap_skips += 1
                    self.skipped_by_reason[f"overlap:{stored.overlap_policy}"] += 1
                    return None
            if may_run:
                counted.run_count += 1
                counted.last_run_at = max(now, stored.last_run_at or now)
            if ended or (limit is not None and counted.run_count >= limit):
                counted.status = ScheduleStatus.COMPLETED
            if await self._save_unchanged(counted, revision):
                return counted if may_run else None
            await _back_off(attempt)
        raise TaskflowError(f"schedule {schedule_id} could not be saved: too many conflicts")

    async def _save_unchanged(self, record: Any, revision: int) -> bool:
        save = getattr(self._persistence, "compare_and_save_schedule", None)
        if save is not None:
            return bool(await save(record, expected_revision=revision))
        await self._persistence.save_schedule(record)  # third-party backend: not atomic
        return True

    async def preview_schedule(self, schedule: Any, *, occurrences: int = 5) -> list[datetime]:
        """Compute upcoming fire times for a schedule without dispatching (SCH-009)."""
        trigger = self._triggers.get(schedule.trigger, schedule.timezone)
        anchor = schedule.start_at or schedule.created_at or await self._now()
        now = await self._now()
        cursor = max(to_utc(now), to_utc(anchor))
        out: list[datetime] = []
        for _ in range(occurrences):
            nxt = trigger.next_fire_time(after=cursor, anchor=to_utc(anchor), last_fire=schedule.last_run_at)
            if nxt is None:
                break
            out.append(to_utc(nxt))
            cursor = to_utc(nxt)
        return out

    async def _build_fire(
        self, schedule: Any, fire_time: datetime, existing_invocation: Any = None
    ) -> tuple[TaskInvocation, TaskMessage]:
        fire_utc = to_utc(fire_time)
        created_at = utcnow()
        ready_at = fire_utc if fire_utc > created_at else None

        if existing_invocation is not None:
            # schedule_once/enqueue_at pre-created the invocation record; reuse it
            invocation = existing_invocation.copy_with(status=TaskState.QUEUED, scheduled_at=fire_utc)
            await self._persistence.update_invocation_fields(
                invocation.id, {"worker_id": None}
            )
            message = TaskMessage(
                id=new_id("msg"),
                invocation_id=invocation.id,
                task_name=invocation.task_name,
                queue=invocation.queue,
                priority=invocation.priority,
                attempt=0,
                headers=dict(invocation.headers),
                ready_at=ready_at,
                created_at=created_at,
            )
            return invocation, message
        invocation_id = new_id("inv")
        invocation = TaskInvocation(
            id=invocation_id,
            task_name=schedule.task_name,
            args=tuple(schedule.args or ()),
            kwargs=dict(schedule.kwargs or {}),
            queue=schedule.queue,
            priority=schedule.priority,
            status=TaskState.QUEUED,
            created_at=created_at,
            scheduled_at=fire_utc,
            correlation_id=schedule.correlation_id,
            tenant=getattr(schedule, "tenant", None),
            tags=tuple(schedule.tags or ()),
            workflow_id=None,
            schedule_id=schedule.id,
            scheduled_fire_time=fire_utc,
            headers={Headers.SCHEMA_VERSION: "1"},
        )
        message = TaskMessage(
            id=new_id("msg"),
            invocation_id=invocation_id,
            task_name=schedule.task_name,
            queue=invocation.queue,
            priority=invocation.priority,
            attempt=0,
            headers=dict(invocation.headers),
            ready_at=ready_at,
            created_at=created_at,
        )
        return invocation, message

    # ------------------------------------------------------------------ #
    async def _recover_delivery_state(self, now: datetime) -> None:
        try:
            self.leases_recovered += await self._queue.recover_expired()
        except Exception:
            logger.exception("queue lease recovery failed; continuing")
        try:
            lost = await self._persistence.requeue_expired_claims(now=now, lease_seconds=0)
            if lost:
                logger.warning("marked %d execution(s) as LOST and requeued them", len(lost))
        except Exception:
            logger.exception("expired-claim requeue failed; continuing")
        try:
            lost_workers = await self._persistence.find_lost_workers(
                heartbeat_timeout=self._heartbeat_timeout, now=now
            )
            if lost_workers and self._events is not None:
                self.lost_workers_detected += len(lost_workers)
                for worker in lost_workers:
                    self._events.emit(
                        WorkerLost(worker_id=worker.id, last_heartbeat=worker.last_heartbeat)
                    )
        except Exception:
            logger.exception("lost worker detection failed; continuing")

    async def _run_retention(self) -> None:
        """Own task, so that a long pass never delays a tick."""
        while not self._stop.is_set():
            try:
                await self.delete_finished()
            except Exception:
                logger.exception("deleting finished tasks failed; continuing in the next pass")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=_RETENTION_INTERVAL)

    async def delete_finished(self) -> int:
        """Delete tasks that finished more than ``retention_days`` ago; returns how many.

        One pass over all tasks in small batches. Several schedulers may do this at
        once: each task is deleted by one of them.
        """
        if self._retention_days is None:
            return 0
        before = await self._now() - timedelta(days=self._retention_days)
        deleted = 0
        cursor: str | None = None
        try:
            while not self._stop.is_set():
                ids, cursor = await self._persistence.delete_finished_invocations(
                    before=before, limit=_RETENTION_BATCH, cursor=cursor
                )
                deleted += len(ids)
                if ids:
                    await self._delete_results(ids)
                if cursor is None:
                    break
                await asyncio.sleep(_RETENTION_PAUSE)
        finally:
            if deleted:
                logger.info(
                    "deleted %d task(s) that finished more than %g day(s) ago",
                    deleted,
                    self._retention_days,
                )
        return deleted

    async def _delete_results(self, invocation_ids: list[str]) -> None:
        """The results may live in a store of their own."""
        delete_many = getattr(self._results, "delete_results", None)
        if delete_many is not None:
            await delete_many(invocation_ids)
        elif self._results is not None:
            for invocation_id in invocation_ids:
                await self._results.delete_result(invocation_id)

    async def _run_cleanup(self, now: datetime) -> None:
        try:
            await self._persistence.cleanup(now=now)
        except Exception:
            logger.debug("persistence cleanup failed; continuing", exc_info=True)
        coordination = getattr(self._coordinator, "_coordination", None)
        if coordination is not None:
            with contextlib.suppress(Exception):
                await coordination.cleanup(now=now)
        if self._recover_workflows is not None:
            try:
                await self._recover_workflows()
            except Exception:
                logger.exception("workflow recovery failed; continuing")


async def _back_off(attempt: int) -> None:
    await asyncio.sleep(random.uniform(0.0, min(0.1, 0.001 * 2 ** min(attempt, 7))))


def _status_after(
    schedule: Any, run_count: int, next_run: datetime | None, *, stuck_at: datetime | None = None
) -> ScheduleStatus | None:
    """``COMPLETED`` when *schedule* has no further runs, else ``None`` (unchanged).

    With *stuck_at*, the next run could not be computed at that time: ``PAUSED``,
    unless the schedule is over anyway.
    """
    if stuck_at is not None:
        return _status_after(schedule, run_count, stuck_at) or ScheduleStatus.PAUSED
    if (
        next_run is None
        or (schedule.max_runs is not None and run_count >= schedule.max_runs)
        or (schedule.end_at is not None and to_utc(next_run) > to_utc(schedule.end_at))
    ):
        return ScheduleStatus.COMPLETED
    return None


def _same_timing(current: Any, claimed: Any) -> bool:
    return bool(
        current.next_run_at == claimed.next_run_at
        and current.trigger == claimed.trigger
        and current.timezone == claimed.timezone
        and current.start_at == claimed.start_at
    )
