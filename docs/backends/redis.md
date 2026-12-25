# Backend reference: Redis

**Extras:** `pip install taskflow[redis]` · **Requires:** Redis 6+ with Lua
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
- `taskflow:sch:due` holds active schedules only, scored by the time they become
  claimable (the due time, or the lease expiry while claimed). One claim script
  call examines at most the claim limit plus 1000 entries.
- Delivery counters live in `taskflow:q:{queue}:deliveries` hashes.
- Persistence data is hash-per-record with index sets; consider Redis AOF
  persistence for durability, and expect O(n) scans for filtered admin lists.
- Evictions (`maxmemory-policy allkeys-lru`) can silently lose tasks — use
  `noeviction` for the taskflow DB.
- Connect failures raise `BackendUnavailableError` immediately (loud, not
  silent).

## Failure behaviour

Backend outages surface as errors on enqueue/dequeue (workers back off and
retry); in-flight messages wait out their leases and are recovered after
reconnect. `BackendDisconnected`/`BackendReconnected` events are emitted by
the health/registry layer when integrations wire it up.
