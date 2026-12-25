# Backend reference: Memory

**Extras:** none (always available).

## Purpose

Local development, unit testing, demonstrations, and small single-process
applications (PRD 18.1).

## Configuration

```python
from taskflow import Scheduler
from taskflow.backends.memory import (
    MemoryQueue, MemoryPersistence, MemoryResultStore, MemoryCoordination,
)

scheduler = Scheduler()   # these are the defaults
```

## Capabilities

| Feature | Support |
|---|---|
| delayed delivery, priorities, FIFO | yes |
| leases / visibility timeout, ack/nack | yes |
| queue pause/resume, purge, capacity limits (backpressure) | yes |
| idempotency keys, transactional outbox, dead letters | yes |
| distributed (multi-process) | **no** |
| durable across restarts | **no** |

## Limitations

- **All data is lost when the process exits.** Never use for tasks whose
  effects must survive a restart.
- Coordination primitives are process-local: rate limits and concurrency
  slots only bind workers inside the same event loop.
- Capacity limits are per-queue via `MemoryQueue(capacities={"reports": 100})`;
  a full queue refuses `MemoryQueue.enqueue()` with `QueueFullError`.
  `scheduler.enqueue()` does not raise with the default configuration: the
  message waits in the outbox until the queue has room.

## Failure behaviour

As long as the process lives, behaviour matches the durable backends (leases,
recovery, retries). Process exit loses everything — by design, and stated
everywhere relevant.
