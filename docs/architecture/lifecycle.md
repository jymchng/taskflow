# Lifecycles and state machines

All lifecycle transitions are defined once, in `taskflow/core/states.py`, and
validated centrally. Invalid transitions raise `InvalidTransitionError`;
races are handled by compare-and-set (`transition_invocation` with
`expected_from`) rather than by the transition table.

## Task invocation

```
PENDING ──→ SCHEDULED ──→ QUEUED ──→ CLAIMED ──→ RUNNING ──→ SUCCEEDED
   │             │            │          │            ├─→ RETRYING ──→ QUEUED
   │             │            │          │            ├─→ FAILED      (next attempt)
   │             │            │          │            ├─→ TIMED_OUT
   │             │            │          │            ├─→ CANCELLED
   │             │            │          │            └─→ QUEUED (handed back / recovered)
   │             │            │          ├─→ QUEUED (released / recovered)
   │             │            │          └─→ FAILED (claim-time failure)
   └─────────────┴────────────┴──────────────→ CANCELLED

FAILED / TIMED_OUT ──→ QUEUED        (manual retry only, attempts reset)
SUCCEEDED / CANCELLED are terminal
```

Mapping to code:

| Transition | Where | Mechanism |
|---|---|---|
| PENDING→SCHEDULED | `schedule_once` / `enqueue_at` | direct persist |
| SCHEDULED→QUEUED | engine fires a pre-created invocation | CAS expected `{SCHEDULED, QUEUED}` + outbox message |
| QUEUED→CLAIMED | worker claim | **CAS** expected `{QUEUED, CLAIMED}` |
| CLAIMED→RUNNING | worker before execution | owned CAS expected `{CLAIMED}` |
| RUNNING→SUCCEEDED | worker finalize | owned CAS expected `{CLAIMED, RUNNING}` |
| RUNNING→RETRYING | worker on retryable failure/timeout | owned CAS expected `{CLAIMED, RUNNING}` |
| RUNNING→QUEUED | draining worker / lease recovery | CAS expected `{CLAIMED, RUNNING}` |
| RETRYING→QUEUED | `Scheduler._submit_retry` | owned CAS expected `{RETRYING}` + outbox message; without outbox a CAS after the enqueue |
| RUNNING→FAILED / TIMED_OUT | worker on exhausted retries | owned CAS + dead letter |
| QUEUED→FAILED / TIMED_OUT | worker: unknown task / queue-wait deadline | CAS + dead letter |
| FAILED→QUEUED | `scheduler.retry_task` | CAS + result deleted |

An *owned* CAS also requires the worker's own execution to be running (see
[guarantees](guarantees.md#stale-worker-ownership-and-fencing)).

The CAS `expected_from` sets intentionally overlap the transition table:
`CLAIMED→CLAIMED` is a valid CAS (redelivery after crash) but not a logical
"transition".

## Schedule entity

`ACTIVE → PAUSED → ACTIVE` (resume keeps a next run
that is still ahead, else computes it from now; `COMPLETED` if past `end_at`),
`ACTIVE → COMPLETED` (max_runs reached, end_at passed, or one-shot fired),
`ACTIVE → PAUSED` also when the engine cannot compute the next run (logged),
`ACTIVE/PAUSED → DELETED` (removed). Engine claims set `locked_by` +
`lease_expires_at`; expired claims are stealable.

## Worker

```
INITIALIZING → STARTING → RUNNING → DRAINING → STOPPED
                                  ↘ FAILED (loop crash)
```

- `start()` registers the worker record + heartbeat.
- `DRAINING` stops claiming, waits `drain_grace` for active tasks, cancels
  the rest, returns their records to `QUEUED` and their messages to the queue,
  deregisters.
- `request_stop()` is signal-safe (SIGINT/SIGTERM handlers, main thread only).

## Execution attempt

`RUNNING → SUCCEEDED | FAILED | TIMED_OUT | LOST | ABANDONED`. `LOST` marks
attempts whose lease expired (worker vanished) — the invocation returns to
`QUEUED` for redelivery. `ABANDONED` marks attempts a draining worker cancelled
and handed back. Attempt records are fence-checked: only the current
claim fence may finalize them.
