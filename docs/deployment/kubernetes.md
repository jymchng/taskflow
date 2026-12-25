# Deployment: Kubernetes

Reference manifest: `deploy/k8s/taskflow.yaml` (ConfigMap,
PersistentVolumeClaim and one Deployment).

## Topology

One pod, with two containers sharing one SQLite database on the claim:

- **scheduler** — fires due schedules; executes nothing itself.
- **worker** — executes queued runs. Its scheduler engine is off.

For schedules without task arguments, `@schedule()` on the task is enough: the
scheduler stores each one once, however often it starts. Schedules that pass
arguments need the init container, which runs a module you provide to create the
ones that do not exist yet; `examples/distributed/schedules.py` is a working
example. Remove the init container if you do not need it.

### Replica limits

Keep `replicas: 1` and the `Recreate` strategy. The `taskflow` CLI supports
only the memory and SQLite backends: with memory, every process has its own
store and scheduled work never reaches a worker, and a SQLite file cannot be
shared between nodes. This means:

- there is no failover; while the pod restarts, nothing fires or runs;
- scale with the worker's `--concurrency` and resource limits, not with pods or
  an HPA;
- the volume needs block storage, not NFS.

For more than one pod, run the `Scheduler` and `Worker` from your own
application code on a shared Redis/PostgreSQL store, in separate scheduler and
worker Deployments. The repository has no manifest for that setup.

## Probes

The worker's probes run `taskflow backend health`, which checks that the
database opens. They do not check that tasks progress. Use the worker's
configuration: with the scheduler's, each probe would briefly run a second
engine.

## Graceful termination

Kubernetes sends SIGTERM and waits `terminationGracePeriodSeconds`. Workers
drain on SIGTERM (stop claiming → finish or requeue). Align:

- `terminationGracePeriodSeconds` > `drain_grace` (WorkerConfig, default 30s)
  > longest tolerable task.

Tasks still running at SIGKILL are recovered by lease expiry — nothing is
lost, but redelivery adds latency.

## Scaling guidance

- Raise worker `--concurrency` (or worker pods, on a shared store) by queue
  depth: `taskflow queue inspect <name>` via Prometheus exporter or a custom
  metric.
- With a shared Redis/PostgreSQL store, one scheduler pair (2 replicas) is
  usually sufficient; the engine tick is lightweight (`tick_interval`).
- Per-task concurrency (`max_concurrency`) and queue limits bind across pods
  when using Redis/PostgreSQL coordination.

## Resource requests/limits

Workers are I/O-bound by default (asyncio): start with small requests. For
`execution_mode="process"` CPU tasks raise CPU limits; process pools
duplicate per pod.

## Config & secrets

Mount the configuration files via ConfigMap; backend URLs/credentials for
application code via Secrets referenced as env vars (`env:`-style `SecretRef`
values resolve inside task code explicitly — taskflow never resolves secrets on
your behalf).
