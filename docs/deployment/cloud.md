# Deployment: cloud environments

General guidance for hosted environments. Only claim what the platform can
support: taskflow needs long-running worker processes (or scheduled one-shot
containers), a reachable Redis/PostgreSQL, and graceful SIGTERM handling.

## AWS

- **ECS/Fargate**: workers as services; stop timeout ≥ drain_grace; use
  ElastiCache (Redis, `noeviction`) and RDS PostgreSQL. ALB not required
  (workers make outbound connections only).
- **SQS adapter (planned, ADR 0006)**: a `SqsQueue` implementing
  `QueueBackend` maps visibility timeouts to leases natively; until shipped,
  run Redis beside ECS.
- **Lambda**: not suitable for long-lived workers; acceptable as a *trigger*
  that enqueues into a running deployment via the scheduler API.

## Google Cloud

- **Cloud Run**: workers can run as Cloud Run *Jobs* (cron-triggered batches);
  long-lived services need min-instances=1 — Cloud Run **Jobs** are the better
  fit. Use Memorystore (Redis) and Cloud SQL (PostgreSQL, private IP).
- **GKE**: see docs/deployment/kubernetes.md; enable Workload Identity for
  backend credentials.

## Azure

- **Container Apps**: KEDA scaling on Redis queue length works well with the
  graceful shutdown contract (SIGTERM + drain).
- **Azure Database for PostgreSQL / Azure Cache for Redis**: standard
  configuration; keep `noeviction` on Redis.

## Cloudflare

- Workers/JS edge cannot host Python asyncio workers — **not supported** as a
  worker runtime. Cloudflare may front the control plane/API that enqueues
  tasks into a reachable deployment.

## Container platforms (Fly.io, Render, Railway)

Suitable: long-running processes + volume/managed datastore + SIGTERM
draining. Set the platform's stop timeout ≥ drain_grace; run exactly one
worker process per instance (scale horizontally, not with in-container
multiprocessing of workers).

## Universal checklist

1. Managed Redis (`noeviction`) and PostgreSQL (14+).
2. SIGTERM → drain; stop timeout > drain_grace.
3. Health/readiness wired (`taskflow backend health`).
4. Structured logs shipped (`configure_logging(structured=True)`).
5. Metrics exposed (`aiotaskflow[metrics]` PrometheusCollector.serve or push).
6. Schedules owned by a highly-available scheduler deployment (2 replicas).
