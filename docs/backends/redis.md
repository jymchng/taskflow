# Backend reference: Redis

**Extras:** `pip install -e ".[redis]"` · **Requires:** Redis 6+ with Lua
scripting enabled (managed services: enable scripting).

## Purpose

Distributed task execution, high-throughput queueing, multi-worker
deployments (PRD 18.3).

## Configuration

```python
from taskflow.backends.redis import (
    RedisQueue, RedisPersistence, RedisResultStore, RedisCoordination,
)

scheduler = Scheduler(
    queue=RedisQueue("redis://localhost:6379/0", prefix="taskflow"),
    persistence=RedisPersistence("redis://localhost:6379/0"),
    results=RedisResultStore("redis://localhost:6379/0"),
    coordination=RedisCoordination("redis://localhost:6379/0"),
)
```

## Capabilities

| Feature | Support |
|---|---|
| distributed atomic operations | yes (all multi-step operations are Lua) |
| delayed delivery, priorities, FIFO within priority | yes |
| leases with renewal, fencing tokens (per-queue INCR) | yes |
| persistence | yes — hashes + secondary indexes |
| rich admin queries (multi-filter pagination) | **limited** — use PostgreSQL persistence for that |
| transactions (multi-key rollback) | no (Lua is atomic but not transactional across failures) |

## Operational notes

- Key prefix is configurable (`prefix=`); all keys live under it — flush with
  care in shared instances.
- Queue recovery scans queues registered in `taskflow:queues`; delayed
  messages are promoted on claim attempts and engine recovery ticks.
- Recovery of crashed workers looks up the attempts of unfinished invocations
  (`claimed`, `running`, `retrying`) on every pass, so its cost does not grow
  with finished tasks. An attempt left open after its invocation had finished is
  found by a walk through the keyspace, about 5,000 keys per pass. Until then its
  history shows it as `running`: with 300,000 keys and the default
  `queue_recovery_interval` of 5 seconds, for up to about 5 minutes. No task
  waits for it.
- `taskflow:sch:due` holds active schedules only, scored by the time they become
  claimable (the due time, or the lease expiry while claimed). One claim script
  call examines at most the claim limit plus 1000 entries.
- `taskflow:q:{queue}:priorities` indexes the priorities in use, so claims do not
  scan the keyspace. To find messages pushed by versions without the index, one
  client scans every 10 seconds. During a rolling upgrade, a priority seen only
  on an old instance can therefore wait about 11 seconds the first time;
  priority 0 and priorities already indexed are found at once.
- Delivery counters live in `taskflow:q:{queue}:deliveries` hashes, and the fence
  of each message's current claim in `taskflow:q:{queue}:claims`. Renewing,
  acknowledging or rejecting with an earlier claim is refused. Workers of versions
  without the claims hash can share the queue; their claims are told apart by the
  delivery counter, but they do not check their own.
- `taskflow:wf:created` holds the creation time of each workflow, for listing the
  newest first. Workflows started by versions without it are listed last, ordered
  by id. `taskflow:wf:status:{status}` sets are checked against the documents
  when listing by status, which reads every workflow with that status.
- Outbox records being relayed sit in `taskflow:outbox:processing` with a claim
  in `taskflow:outbox:claims`. If the relay fails or its process dies, they are
  relayed again once the claim expires (after 30 seconds by default).
- Invocation and schedule hashes hold their arguments twice when they contain
  types plain JSON lacks (datetimes, tuples, bytes and so on): `args`/`kwargs`
  as plain JSON, and `args_typed`/`kwargs_typed` with the types and a digest of
  the plain field. The typed copy is used only while that digest matches.
  During a rolling upgrade, tasks run by older instances still get the plain
  form. If an older instance changes the arguments (a dead-letter retry with new
  `kwargs`), the plain form it wrote is used. Records written by earlier versions
  have no typed copy and load as before. Arguments the JSON serializer cannot
  encode (a task with its own `serializer`) are stored as plain JSON only.
- Persistence data is hash-per-record with index sets; consider Redis AOF
  persistence for durability. Admin lists compare the filtered fields of every
  candidate record, in pipelines of 500, and read whole records for the
  requested page only. Lists of invocations filtered by status read the
  invocations in that status; other filters look at all of them.
- A fire of a schedule with an overlap policy other than `allow` looks at the
  unfinished invocations only, so its cost does not grow with finished tasks.
- Evictions (`maxmemory-policy allkeys-lru`) can silently lose tasks — use
  `noeviction` for the taskflow DB.
- Connect failures raise `BackendUnavailableError` immediately (loud, not
  silent).
- `health()` and connection errors show the URL with its password as `***`.

## Failure behaviour

Backend outages surface as errors on enqueue/dequeue (workers back off and
retry); in-flight messages wait out their leases and are recovered after
reconnect. `BackendDisconnected`/`BackendReconnected` events are emitted by
the health/registry layer when integrations wire it up.
