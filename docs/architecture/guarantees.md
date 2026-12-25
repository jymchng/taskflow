# Execution guarantees and delivery semantics

This document states precisely what taskflow guarantees — and what it does
**not**. Nothing here is marketing: each statement has a corresponding test in
`tests/reliability/`.

## Delivery semantics

**taskflow delivers at-least-once.** The default acknowledgement strategy
acks a message only after:

1. the invocation record reached a terminal (or `RETRYING`) state via an
   atomic compare-and-set, **and**
2. the result record is durably persisted, **and**
3. the execution record is finalized (fence-checked). It stays running until
   then, so an attempt that dies earlier is still found by recovery (on Redis,
   [some passes later](../backends/redis.md#operational-notes) if its invocation
   had already finished).

Crash windows and their consequences:

| Crash between | Consequence | Recovery |
|---|---|---|
| claim and record-CAS | message stays in-flight | queue lease expiry → redelivery |
| start and finish of the task body | record stays RUNNING, message in-flight | message is redelivered but deferred until recovery returns the record to QUEUED, then claimed and executed again |
| record-CAS and result persist | result missing, record terminal | redelivery claim finds terminal record → acked without executing |
| result persist and ack | result persisted, message redelivered | same as above; no re-execution |

**Exactly-once is not provided and not claimed.** The window between terminal
CAS and ack means a crash can redeliver a finished task; the duplicate is
acked without re-running business logic, but the *business effect* of the
first execution already happened once — combined with at-least-once redelivery
of in-flight work, exactly-once cannot be claimed. Use
`enqueue(..., idempotency_key=...)` for business-level deduplication: backends
with unique constraints / `SET NX` (SQLite, PostgreSQL, Redis, memory) reject
duplicate keys atomically within the configured retention window.

## Stale worker ownership and fencing

Every claim increments a per-message fence counter (SQLite/PostgreSQL) or
per-queue INCR (Redis). Claim sequence:

1. worker A claims (fence=5), starts executing;
2. A stalls; queue lease expires; recovery requeues the message;
3. worker B claims (fence=6);
4. A finishes and attempts to finalize.

Status alone cannot tell A from B, because B's claim is also `CLAIMED` or
`RUNNING`. Every transition a worker makes after its claim therefore carries an
`ExecutionClaim` (its execution id and fence), and the backend checks in the
same atomic operation that this execution is still running. A's execution
stopped running when recovery marked it `LOST`, or when B's execution started:
starting one ends every earlier running execution of the invocation. A's
compare-and-set fails, A raises `LeaseLostError` and **never acks, requeues or
writes results**. B's result is authoritative. This covers success, failure,
retry, timeout, cancellation, starting the task body, and handing a task back
while draining; it is verified by
`test_stale_owner_cannot_settle_the_new_owners_claim`.

What fencing does not cover:

- **Side effects of A's task body.** It may have run to completion.
- **Events and failure hooks.** A stale attempt that timed out still emits
  `TaskTimedOut` and runs `on_timeout` before its outcome is refused.
- **Backends without the `fenced_transitions` capability.** The worker logs a
  warning when it is created and compares only the status, so a stale owner can
  still overwrite the new owner's outcome. All built-in backends declare it.
  Queues have the same split: without `fenced_claims`, a stale owner can requeue,
  acknowledge or keep leasing the new owner's message.
- **Rolling upgrades from a version without fencing.** Stored records keep
  their format and need no migration, and claims made by the previous version
  finish or are recovered normally. Workers of the previous version are not
  fenced, though: until the last one has stopped, a stale one can still
  overwrite a newer claim.

## Leases and heartbeats

- Queue claims carry a visibility lease (`lease_seconds`, default 300s).
- The execution record carries a lease of the same length. Recovery requeues
  an invocation when this one expires.
- Workers renew both leases of every in-flight task each `heartbeat_interval`
  (default 30s), so a task may run for longer than `lease_seconds`. Keep
  `heartbeat_interval` well below `lease_seconds`: a lease that expires between
  two heartbeats is treated as a crash.
- The record lease is renewed by one atomic operation that requires the attempt
  to be running under the worker's own fence. If it is refused, the worker has
  lost ownership: it cancels the context and stops renewing the message too.
- Any other renewal failure (lost connectivity, expired message lease) also
  marks the execution context cancelled so the task can stop early.
- A third-party persistence backend without `renew_execution_lease` keeps the
  old behaviour: tasks longer than `lease_seconds` are requeued while running.
- Recovery (`queue.recover_expired` + `persistence.requeue_expired_claims`)
  runs on every engine tick (default every 5s).

## Duplicate delivery

Redelivery of a message whose invocation is already terminal is detected by
the claim and acked without
executing. Verified by `test_duplicate_delivery_is_executed_once`.

A claim moves the invocation to `CLAIMED` and stores the attempt with its lease
in one atomic operation. While that lease is valid, no other worker can claim
the invocation; a duplicate message is deferred as described below. An
invocation left `CLAIMED` by a dead worker can be claimed again once the lease
has expired.

A message whose invocation is still `RUNNING` is **never acked and never used
to take the invocation over**. The worker cannot tell a crashed owner from a
live one, so it returns the message to the queue with a delay (half its
`lease_seconds`, at most 5 seconds) and counts it as `deferred`. Two things
move a record from `RUNNING` back to `QUEUED`, each atomically: recovery, once
the attempt's recorded lease has expired (the attempt becomes `LOST` in the same
operation), and a draining worker handing back
its own task. After a crash the task therefore restarts within about the
remaining lease plus one recovery interval plus one deferral delay. Verified on
memory and SQLite by `tests/reliability/test_running_redelivery.py`.

An invocation is also not finished while it is `RETRYING`: its worker has
recorded the failure and is about to submit the retry. Its messages are deferred
in the same way. If no attempt of a `RETRYING` or `RUNNING` invocation is running
any more, because its worker died and recovery declared the attempt lost, the
message puts the invocation back to `QUEUED` and starts it. Verified on memory,
SQLite and Redis by `tests/reliability/test_finalize_crash_points.py`, which
kills the worker before each backend call it makes after a failed attempt.
Workers of versions before this rule still ack such messages, so a retry can be
lost until all workers are upgraded.

## Draining

An attempt that outlives `drain_grace` is cancelled, and the worker waits up to
5 seconds for it to unwind. It then returns the record to `QUEUED`, marks the
attempt `ABANDONED` and requeues the message, in that order, so another worker
can start the task immediately. Async code that suppresses cancellation for
longer, and thread or process code (which cannot be terminated), may still be
running when the task starts elsewhere.

An attempt that has already ended is not cancelled at `drain_grace`: the worker
gives it up to 5 more seconds to store its result and acknowledge the message.
If the stores take longer than that, the outcome is the same as after a crash at
that point.

`Worker.stop()` returns only once the worker has stopped claiming. It waits for
the poll in progress (`poll_timeout`) and returns a message that this poll still
claims. A poll that lasts more than 5 seconds after draining is cancelled; a
message it claims at that moment becomes available again when its lease expires.

`Scheduler.stop(grace=...)` gives attempts that are still running the same
`grace` plus 5 seconds, then closes the backends without them. It does not wait
again for an attempt that the worker has already given up.

Python waits for running threads before a process exits. The `taskflow` program
therefore ends itself once it has requeued its tasks and closed its stores: task
code that is still running is cut off, and the exit code is `3`. `atexit` hooks
do not run then. In your own program, `Worker` and `Scheduler` never end the
process, so it lives until the code returns.

## Concurrent scheduling

Schedule claims are atomic per schedule: SQLite/PostgreSQL use
transactions with row locking; Redis uses Lua read-check-write. Two engines
evaluating the same due schedule produce exactly one dispatch per fire —
verified by `test_two_schedulers_do_not_double_fire` (two schedulers, one
SQLite file).

A `fire_all` backlog is dispatched under one such claim, verified by
`test_backlog_is_dispatched_once_by_two_schedulers`. If the scheduler crashes
part-way, or the claim lease expires first, fires can be dispatched again.

A `@schedule()` declaration has one stored schedule however many schedulers
start, and however often: see [scheduling](../guides/scheduling.md#declaring-schedules-in-code).

## Clock drift

Claim and misfire predicates compare against the **backend clock** where the
backend provides one (SQLite `julianday('now')`, PostgreSQL `now()`, Redis
`TIME`), so worker host drift cannot starve or double-claim work.

## Retries

Retry decisions are pure functions of `(exception, attempt)`:
`retry_on` / `non_retryable_on` (non-retryable wins) / custom predicate /
attempt budget. Delays: fixed, linear, exponential, ±25% jitter, custom
strategy; clamped to `max_delay`. Retries re-enqueue the serialized payload
with `attempt+1` — no uncontrolled duplicate executions: the RETRYING CAS
happens before the original message is acked. The failed attempt is finished only
after its retry was submitted. A worker that dies in between leaves it to be
declared lost, and the same attempt runs again; if the retry message was already
submitted, it may start the task without waiting for the retry delay. A worker
that lost its lease meanwhile, for example in a slow `on_retry` hook, does not
submit the retry. When the outbox is used, the retry message and the move to
`QUEUED` are one atomic operation.

## Dead letters

A task that fails finally gets exactly one dead letter for it: the terminal
state (`FAILED`, or `TIMED_OUT`, also when the queue-wait deadline passed or no
worker knows the task) and the dead letter are written in one atomic operation.
A run that fails again after a manual retry gets another one. Two exceptions:

- A schedule fire refused for its payload size is a `FAILED` run without a dead
  letter, because it was never accepted.
- A persistence backend without the `transition_effects` capability stores the
  dead letter just after the state. A worker that dies in between leaves the task
  without one. All built-in backends declare it.

## Timeouts and termination

- **Async tasks**: enforced with `asyncio.timeout` — the coroutine itself is
  cancelled at the deadline.
- **Thread/process tasks**: the awaiting side stops waiting at the deadline
  and the attempt is marked `TIMED_OUT`; the underlying thread/process is
  *abandoned*, not killed. Python cannot safely terminate arbitrary sync code,
  and taskflow does not pretend otherwise. Long tasks should poll
  `context.is_cancelled()` for cooperative shutdown.
- **Process task whose child dies**: that attempt fails and follows the retry
  policy; process tasks in other children are not affected. The task may have
  done part of its work before the child died, so it should be idempotent.

## Cancellation

- Pending/queued/retrying: CAS to `CANCELLED`; queued messages are acked
  without executing at claim time. A worker about to submit a retry does not
  bring the task back: it changes the status only while it is still `RETRYING`.
  The same holds for a one-off run (`schedule_once`) cancelled as it fires.
  Workers of earlier versions, and backends without the `transition_effects`
  capability, can still undo a cancel at that moment.
- Claimed, for example waiting for a concurrency slot: CAS to `CANCELLED` too,
  from any process. The worker then cannot start the task and acks its message.
- Running: cooperative, and only in the process that runs the attempt. Its
  executor cancels the asyncio task (async kinds) or signals the context
  (thread/process kinds). `cancel()` returns `True` once the attempt was asked
  to stop; a task that ignores the request can still succeed.
- Running in another process, or just finishing: not cancelled. `cancel()`
  returns `False` and changes nothing. There is no message between processes
  that asks a remote attempt to stop. `taskflow task cancel` always runs in a
  process of its own, so it cannot stop a running task.
- Workflows: cancel marks pending steps cancelled. Running steps are cancelled
  as above, so one that runs in another process runs to its end.

## Transactional dispatch (outbox)

On backends with real transactions (SQLite, PostgreSQL), saving an invocation
and its dispatch intent commit in **one transaction**; the engine relays
outbox rows to the queue afterwards. This prevents committing a task record
with no dispatch intent. Redis uses an atomic list relay.

A scheduler claims records under a 30 second lease before relaying them, so any
number of schedulers relay each record once. If one dies, another relays its
records after the lease. The relay is still at-least-once: a crash between
enqueue and mark-sent, or a queue call that stalls past the lease, can duplicate
a *delivery*, which duplicate-delivery protection handles.

**Rolling upgrades:** schedulers of an older version relay without a lease and
their workers claim in two steps. Duplicates end once the last one has stopped.

## Workflow transitions

A workflow document changes only by compare-and-set on its `revision`. A
transition is computed on a private copy, saved, and only then are its events,
cancellations and enqueues performed; a process that loses the save reloads and
starts over. Concurrent completions on any number of schedulers therefore
enqueue each step, map member and compensation once per attempt.

Steps are **reserved, then enqueued**: the winning save already contains the
invocation id. This includes the first save of a new workflow, so nobody ever
sees it with first steps that look unclaimed.

- Crash before the save: nothing happened; the next advance repeats the work.
- Crash after the save, before the enqueue: the reservation has no invocation
  record. When it is 60 seconds old, the next advance enqueues it under the
  same id and logs a warning.
- The next advance comes from another step's completion or from the engine,
  which advances unfinished workflows every `cleanup_interval` (60 s), up to
  100 running, 100 compensating and 100 suspended ones per pass. Each pass
  continues with the workflows not visited yet, so none is starved, even while
  new ones keep arriving. Without a running engine only
  completion events recover a workflow.

**Cancelling between the save and the enqueue.** The cancelling process finds no
invocation to cancel yet. The process that enqueues therefore reads the
workflow again afterwards and cancels what it enqueued for steps that were
cancelled meanwhile. Two small windows remain:

- a worker can start the step in the moment between the enqueue and that check.
  It is then cancelled like any running step, which only reaches a worker in
  the same process;
- if the enqueuing process crashes in that moment, the step runs although its
  workflow is cancelled. The workflow stays cancelled and no later step runs.

This is at-least-once, not exactly-once. A step can be enqueued twice if one
enqueue call stalls for more than 30 seconds and then still succeeds. Backends
without the outbox capability, and schedulers with the engine disabled, save
the invocation and send its message separately: a crash between those two loses
the message, as for any other task.

Documents without a `revision` (written by 0.3.0 and earlier) count as revision
0 and are upgraded by their next save. Older processes save without comparing,
so duplicates remain possible until every scheduler and worker is upgraded.

## What is NOT guaranteed

- **Records are not kept forever if `retention_days` is set.** Finished tasks are
  then deleted for good. The state is checked in the same atomic operation that
  deletes, so a task retried meanwhile stays, and unfinished work is never deleted.
  See [Deleting finished tasks](../guides/reliability.md#deleting-finished-tasks).
- Exactly-once execution (see above).
- Durable workflow execution across scheduler crashes — workflow state is
  persisted and a crash mid-advance is recovered (see above), but
  continuation depends on a running scheduler. **Planned**: durable
  execution engines (ADR 0006).
- Hard termination of running threads/processes on shutdown — after the
  grace period, tasks are cancelled cooperatively; blocking code that ignores
  the cancellation flag runs until it returns or the process ends. The
  `taskflow` program ends right after draining, see [Draining](#draining).
- FIFO ordering across priorities (priority first, FIFO within a priority —
  on backends that declare `priority` capability).
