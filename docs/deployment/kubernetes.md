# Deployment: Kubernetes

Reference manifests: `deploy/k8s/` (scheduler Deployment, worker Deployment +
HPA, Service for metrics, ConfigMap).

## Topology

- **scheduler** — 2 replicas recommended (atomic schedule claims make
  instances safe; a second instance provides failover).
- **worker** — horizontally scaled Deployment (or HPA on queue depth via
  your autoscaler of choice).
- **redis / postgres** — external managed services (or in-cluster StatefulSets
  — out of scope here).

## Worker deployment essentials

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: taskflow-worker
spec:
  replicas: 3
  template:
    spec:
      terminationGracePeriodSeconds: 45   # ≥ drain_grace
      containers:
        - name: worker
          image: registry.example.com/myapp:latest
          command: ["taskflow", "--config", "/etc/taskflow/taskflow.toml",
                    "worker", "start", "--app", "myapp.tasks"]
          readinessProbe:
            exec: { command: ["taskflow", "--config", "/etc/taskflow/taskflow.toml", "backend", "health"] }
            initialDelaySeconds: 5
            periodSeconds: 15
          livenessProbe:
            exec: { command: ["taskflow", "--config", "/etc/taskflow/taskflow.toml", "backend", "health"] }
            initialDelaySeconds: 30
            periodSeconds: 60
          resources:
            requests: { cpu: "500m", memory: "256Mi" }
            limits: { cpu: "2", memory: "1Gi" }
          lifecycle:
            preStop:
              exec: { command: ["sleep", "5"] }   # let LB/loop quiesce
```

## Graceful termination

Kubernetes sends SIGTERM and waits `terminationGracePeriodSeconds`. Workers
drain on SIGTERM (stop claiming → finish or requeue). Align:

- `terminationGracePeriodSeconds` > `drain_grace` (WorkerConfig, default 30s)
  > longest tolerable task.

Tasks still running at SIGKILL are recovered by lease expiry — nothing is
lost, but redelivery adds latency.

## Scaling guidance

- Scale workers on queue depth: `taskflow queue inspect <name>` via
  Prometheus exporter or a custom metric.
- One scheduler pair (2 replicas) is usually sufficient; the engine tick is
  lightweight (`tick_interval`).
- Per-task concurrency (`max_concurrency`) and queue limits bind across pods
  when using Redis/PostgreSQL coordination.

## Resource requests/limits

Workers are I/O-bound by default (asyncio): start with small requests. For
`execution_mode="process"` CPU tasks raise CPU limits; process pools
duplicate per pod.

## Config & secrets

Mount `taskflow.toml` via ConfigMap; backend URLs/credentials via Secrets
referenced as env vars (`env:`-style `SecretRef` values resolve inside task
code explicitly — taskflow never resolves secrets on your behalf).
