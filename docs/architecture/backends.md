# Backend protocols, capabilities and composition

## Protocol families

Every backend family is a `typing.Protocol` in `src/taskflow/`:

| Protocol | File | Key operations |
|---|---|---|
| `QueueBackend` | `queue/protocols.py` | `enqueue`, `dequeue` (atomic claim + lease), `renew_lease`, `acknowledge`, `reject`, `recover_expired`, `purge`, `pause/resume`, `stats`, `capabilities`, `now`, `health` |
| `PersistenceBackend` | `persistence/protocols.py` | invocation CRUD + `transition_invocation` CAS, executions with fences, schedule claim/release, workers + lost detection, dead letters, idempotency, outbox, workflows, cleanup |
| `ResultStore` | `results/protocols.py` | `save_result`, `get_result`, `delete_result`, `purge_expired` |
| `CoordinationBackend` | `backends/base.py` | `acquire_lock` (fencing), `release_lock`, `renew_lock`, `incr_window_counter`, `record_and_count`, `token_bucket_take`, `lease_set_*` |

Each protocol documents required methods, error behaviour, concurrency
expectations and resource ownership. Implementations must be safe for
concurrent async use; `distributed: True` further promises cross-process
safety.

## Capability discovery

Backends declare what they support; taskflow refuses to pretend otherwise
(PRD 17.5):

```python
caps = queue.capabilities()           # QueueCapabilities dataclass
caps.delayed_delivery, caps.priority, caps.fifo, caps.visibility_timeout,
caps.acknowledgement, caps.at_least_once, caps.distributed, caps.durable, ...
```

`Scheduler.start()` validates critical requirements (`acknowledgement`,
`at_least_once`) and raises `UnsupportedCapabilityError` listing missing
features. Request features through the same capability flags — never by
trying operations and hoping.

## Composition

Any queue × any persistence × any results × any coordination combine
freely (PRD 17.2):

```python
Scheduler(queue=RedisQueue(...), persistence=SQLitePersistence(...))       # valid
Scheduler(queue=RabbitMQQueue(...), persistence=PostgresPersistence(...))  # future
```

Defaults: memory for everything (zero configuration, zero persistence).

## Conformance suites

Third-party backends are tested with the same suites used by built-ins:

- `tests/contract/test_contract_queue.py` — FIFO/priority, delayed delivery,
  lease recovery/renewal, reject/requeue, pause/resume, purge, stats,
  concurrent claims.
- `tests/contract/test_contract_persistence.py` — invocation round-trips, CAS
  transitions, execution fences, schedule claim exclusivity + expiry steal,
  idempotency, outbox, dead letters, workers, workflows, results,
  coordination primitives.

See [../development/custom_backend.md](../development/custom_backend.md) for
the step-by-step recipe.
