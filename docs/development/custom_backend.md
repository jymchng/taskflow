# Guides: custom backends

Every backend family is a Protocol plus a conformance suite. A third-party
backend is first-class: implement the protocol, pass the suite, ship it.

## Which protocol?

| You want to add... | Implement | Suite |
|---|---|---|
| a message transport | `QueueBackend` (`taskflow/queue/protocols.py`) | `tests/contract/test_contract_queue.py` |
| durable records on a new store | `PersistenceBackend` (`persistence/protocols.py`) | `tests/contract/test_contract_persistence.py` |
| a result store | `ResultStore` (`results/protocols.py`) | same persistence suite |
| coordination on a new system | `CoordinationBackend` (`backends/base.py`) | same persistence suite |
| a new execution environment | `Executor` (`execution/executor.py`) | `tests/unit/test_executors.py` patterns |
| a serialization format | `Serializer` (`serialization/protocols.py`) | round-trip + security tests |
| a trigger type | `build_trigger` registration | `tests/unit/test_cron.py` patterns |

## Recipe (queue example)

1. **Implement the protocol** — subclass nothing; just satisfy the interface.
   Respect the documented contract: atomic claims with leases, priority order,
   lease recovery, idempotent connect/close, backend clock in `now()`.

   ```python
   class NATSQueue:
       def __init__(self, url: str): ...
       async def connect(self) -> None: ...
       async def close(self) -> None: ...
       async def now(self) -> datetime: ...
       def capabilities(self) -> QueueCapabilities:
           return QueueCapabilities(delayed_delivery=True, priority=False, ...)
       async def enqueue(self, message: TaskMessage) -> None: ...
       async def dequeue(self, *, queues, timeout, lease_seconds) -> ClaimedMessage | None: ...
       async def renew_lease(self, claimed, *, lease_seconds) -> datetime: ...
       async def acknowledge(self, message_id, *, queue, claim=None) -> None: ...
       async def reject(self, message_id, *, queue, requeue=False, delay=None, claim=None) -> None: ...
       async def recover_expired(self) -> int: ...
       async def purge(self, queue) -> int: ...
       async def pause(self, queue) -> None: ...
       async def resume(self, queue) -> None: ...
       async def stats(self, queue) -> QueueStats: ...
       async def depths(self, queues) -> dict[str, int]: ...
       async def health(self) -> dict[str, Any]: ...
   ```

2. **Declare capabilities honestly.** If the transport cannot do priority,
   say so — taskflow will route without priority rather than silently
   misbehave. Validation raises `UnsupportedCapabilityError` for missing
   critical features.

3. **Run the conformance suite** against your implementation:

   ```python
   # tests/contract/test_contract_queue.py — add your fixture branch:
   if param == "nats":
       from nats_queue import NATSQueue
       q = NATSQueue("nats://localhost:4222")
   ```

   All queue tests must pass. For persistence/coordination backends the
   equivalent suite is `test_contract_persistence.py` (CAS transitions,
   schedule claim exclusivity, fences, idempotency, outbox, dead letters,
   locks/counters/lease sets).

4. **Document** configuration, capabilities, limitations, deployment
   requirements, failure behaviour and performance notes
   (see docs/backends/redis.md for the expected shape).

## Points that commonly bite implementers

- **Atomicity**: claims and CAS transitions must be atomic under concurrency —
  transactions (`FOR UPDATE SKIP LOCKED`), Lua scripts, or single-threaded
  primitives. Application-level check-then-write is not acceptable.
- **Schedule writes**: implement `compare_and_save_schedule` atomically (insert
  if absent, or update if the revision matches). Without it `@schedule()`
  declarations still work, but a change made between the check and the write can
  be overwritten.
- **Clock**: use the backend clock in claim predicates where available
  (`now()`), so multi-host deployments tolerate drift.
- **Leases**: expiry-based recovery is what makes worker crashes safe; a
  transport without visibility timeouts must emulate them or declare the
  capability false (and lose crash-recovery guarantees — say so in docs).
  Persistence backends must also implement
  `renew_execution_lease(execution_id, *, fence, lease_seconds) -> bool`: one
  atomic update that succeeds only while the execution is running under that
  fence. Without it, tasks longer than the lease are requeued while running.
- **Atomic claims**: implement `claim_invocation(execution) -> TaskInvocation |
  None` in one atomic operation (see `persistence/protocols.py`). Without it
  workers change the status and store the execution in two steps, so a duplicate
  message can take a `CLAIMED` invocation from a live worker.
- **Concurrency slots**: a coordination backend shared between workers should
  implement `lease_set_renew(leases, *, ttl, now)` (see `backends/base.py`),
  which workers call with each heartbeat. Without it a task that runs longer than
  5 minutes loses its slots, and more tasks run than the limit allows. Also
  implement `lease_set_try_add(key, member, *, limit, ttl, now)` as one atomic
  operation. Without it many waiting tasks can hold each other up for long.
- **Fenced transitions**: declare `fenced_transitions=True` in
  `PersistenceCapabilities` only if `transition_invocation(owner=...)` checks,
  atomically with the status, that `owner.execution_id` is running under
  `owner.fence`, and `start_execution` atomically marks the invocation's other
  running executions `LOST`. Without the capability workers never pass `owner`,
  log a warning, and cannot stop a stale worker from overwriting a newer claim.
- **Transition effects**: declare `transition_effects=True` only if
  `transition_invocation()` also takes `headers`, `scheduled_at`, `dispatch` and
  `dead_letter`, and writes all of them in the same atomic operation as the
  status, or none if the transition is refused. Without it a crash can leave a
  failed task without a dead letter, and a cancel can be undone while a retry is
  submitted or a one-off run fires.
- **Retention**: declare `retention=True` only if you implement
  `delete_finished_invocations(before, limit, cursor)` as described in
  `persistence/protocols.py`: it checks the state in the same atomic operation
  that deletes. Without it `retention_days` has no effect, and the scheduler logs
  a warning when it starts.
- **One-offs**: implement `save_scheduled_invocation(invocation, schedule)` so
  that both records are stored or neither. It is optional: without it, or if a
  subclass of a built-in backend overrides only `save_invocation` or
  `save_schedule`, the scheduler makes the two saves one after the other, and a
  process that dies in between leaves a run that never fires.
- **Fenced claims**: declare `fenced_claims=True` in `QueueCapabilities` only if
  `renew_lease()`, `acknowledge(claim=...)` and `reject(claim=...)` atomically
  refuse, with `MessageNotFoundError`, a claim that is no longer the current one.
  Compare something unique to each claim, such as the lease token. Workers then
  pass the claim. Without the capability they call `acknowledge()` and `reject()`
  without `claim`, and a worker that lost its lease can remove or requeue a
  message its new owner is running.
- **Fencing**: monotonic per-claim counters; persisted across releases of the
  lock/message so tokens never repeat.

## Shipping

Add an extras group in `pyproject.toml` (e.g. `nats = ["nats-py"]`), export
the class lazily from `taskflow/backends/__init__.py`, and add a
`docs/backends/<name>.md` page.
