# Deployment: Docker & Docker Compose

Reference assets live in `deploy/` (Dockerfile, docker-compose.yml).

## Services

- **worker** — runs `taskflow worker start`, scaled horizontally
  (`docker compose up --scale worker=4`);
- **scheduler** — runs `taskflow scheduler start` (one or more; claims are
  atomic so multiple instances are safe);
- **redis** — queue transport;
- **postgres** — persistence + results;
- healthchecks on redis/postgres gate worker/scheduler startup
  (`depends_on.condition: service_healthy`);
- persistent volumes for postgres data.

## Dockerfile essentials

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[redis,postgres]"
COPY myapp ./myapp
CMD ["taskflow", "--config", "/app/taskflow.toml", "worker", "start", "--app", "myapp.tasks"]
```

## Compose outline

```yaml
services:
  redis:
    image: redis:7-alpine
    command: ["redis-server", "--noeviction"]   # never evict task keys
    healthcheck: { test: ["CMD", "redis-cli", "ping"], interval: 5s, retries: 10 }
  postgres:
    image: postgres:16-alpine
    environment: { POSTGRES_USER: taskflow, POSTGRES_PASSWORD: taskflow, POSTGRES_DB: taskflow }
    volumes: [pgdata:/var/lib/postgresql/data]
    healthcheck: { test: ["CMD-SHELL", "pg_isready -U taskflow"], interval: 5s, retries: 10 }
  scheduler:
    build: .
    command: taskflow --config /app/taskflow.toml scheduler start --app myapp.tasks
    depends_on:
      redis: { condition: service_healthy }
      postgres: { condition: service_healthy }
  worker:
    build: .
    command: taskflow --config /app/taskflow.toml worker start --app myapp.tasks --queues default,reports
    depends_on:
      redis: { condition: service_healthy }
      postgres: { condition: service_healthy }
    stop_grace_period: 40s        # ≥ drain_grace
volumes: { pgdata: {} }
```

## Graceful shutdown

Docker sends SIGTERM then SIGKILL after `stop_grace_period`. Workers drain on
SIGTERM; set `stop_grace_period` above your longest tolerable task and keep
`WorkerConfig.drain_grace` below it.

## Configuration

Mount a `taskflow.toml` (or use environment variables — `TASKFLOW_*`), e.g.:

```toml
[taskflow]
backend = "postgres"
postgres_dsn = "postgresql://taskflow:taskflow@postgres:5432/taskflow"

[redis]
url = "redis://redis:6379/0"
```

(When `backend = "postgres"` pair it with a Redis queue in code, or use the
programmatic composition shown in docs/backends/.)
