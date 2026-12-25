# Deployment: Docker & Docker Compose

The console stack lives at the repository root; a stack without the console is
in `deploy/`:

| File | Purpose |
| --- | --- |
| `Dockerfile` | Multi-stage image: a builder produces the wheel, a slim runtime installs it. |
| `.dockerignore` | Keeps the context to what the wheel build needs. |
| `docker-compose.yml` | Reference stack: `web`, `worker`, `postgres`, `redis`. |
| `deploy/docker-compose.yml` | [Scheduler and workers](#scheduler-and-workers-without-the-console) without the console. |
| `deploy/Dockerfile` | Image for that stack; also contains `examples/`. |
| `deploy/compose/taskflow.toml` | Worker configuration used by both compose stacks. |
| `deploy/compose/scheduler.toml` | Scheduler configuration used by `deploy/docker-compose.yml`. |

## What the image contains

- `python:3.12-slim` (the same minor as the CI floor for `requires-python >=3.12`).
- The `taskflow` wheel plus the `web` extra by default. Override at build time:
  `--build-arg TASKFLOW_EXTRAS=web,redis,postgres`.
- No compiler or source tree in the final stage.
- A non-root user, `taskflow` (uid/gid `10001`), and a `/data` volume for the
  console database.
- `EXPOSE 8000`, a `HEALTHCHECK` against `/api/health`, and
  `CMD ["python", "-m", "taskflow.webadmin"]`.

## Build

```bash
docker build -t taskflow:local .
# workers that import the Redis/PostgreSQL drivers:
docker build --build-arg TASKFLOW_EXTRAS=web,redis,postgres -t taskflow:workers .
```

## Run the web console

```bash
docker run --rm -p 8000:8000 -v taskflow-data:/data taskflow:local
curl http://127.0.0.1:8000/api/health
# {"status":"ok","version":"...","scheduler_running":true,...}
```

- API docs: <http://127.0.0.1:8000/api/docs>
- The container defaults to `TASKFLOW_WEBADMIN_HOST=0.0.0.0`, which is required
  for `-p` to reach the process; the bare `python -m taskflow.webadmin` default
  is `127.0.0.1`.
- The image serves the API only. To serve the built SPA from the same process,
  build `web/` and mount it:

  ```bash
  (cd web && npm ci && npm run build)
  docker run --rm -p 8000:8000 \
    -v taskflow-data:/data \
    -v "$PWD/web/dist:/app/web-dist:ro" \
    -e TASKFLOW_WEBADMIN_WEB_DIST=/app/web-dist \
    taskflow:local
  ```

## Other entry points

The image ships the full CLI, so override `CMD` for workers, schedulers or
one-off commands:

```bash
# CLI
docker run --rm taskflow:local taskflow --help
docker run --rm taskflow:local taskflow doctor

# worker (mount your app and config)
docker run --rm \
  -v "$PWD/taskflow.toml:/etc/taskflow/taskflow.toml:ro" \
  -v "$PWD/myapp:/app/myapp:ro" \
  -w /app \
  taskflow:local \
  taskflow --config /etc/taskflow/taskflow.toml worker start \
    --app myapp.tasks --queues default,reports --concurrency 8

# scheduler
docker run --rm ... taskflow:local \
  taskflow --config /etc/taskflow/taskflow.toml scheduler start --app myapp.tasks

# console through the CLI instead of the module entry point
docker run --rm -p 8000:8000 taskflow:local \
  taskflow web serve --host 0.0.0.0 --port 8000
```

## Docker Compose

```bash
docker compose up --build          # web on http://localhost:8000
docker compose logs -f web
docker compose up --scale worker=4 # more executors
docker compose down               # keep volumes
docker compose down -v            # drop all state
```

Services:

- **web** - the console (`python -m taskflow.webadmin`) on port 8000, with
  `TASKFLOW_WEBADMIN_*` wired and a named `taskflow-data` volume.
- **worker** - the same image, command overridden to `taskflow worker start`.
  It shares the SQLite database with `web` and runs with the scheduler engine
  off (`deploy/compose/taskflow.toml`), so it only executes queued work.
- **postgres** - `postgres:16-alpine`, health-checked, `postgres-data` volume.
- **redis** - `redis:7-alpine` with `--maxmemory-policy noeviction
  --appendonly yes`, health-checked, `redis-data` volume.
- Worker startup is gated on healthy `web`, `postgres` and `redis`
  (`depends_on.condition`), and `stop_grace_period: 40s` leaves room for
  `WorkerConfig.drain_grace` (30 s) on SIGTERM.

### What is demo-only

- The console and worker share one SQLite file. SQLite allows a single writer;
  it is fine for a demo, not for a busy multi-worker deployment.
- PostgreSQL and Redis use throwaway credentials (`taskflow`/`taskflow`) and
  are provisioned for applications that compose those backends through the
  Python API. The `taskflow` CLI currently wires the SQLite backend only, so
  the compose worker does not consume them; the URLs are in
  `deploy/compose/taskflow.toml` for app code that does.
- The API is open unless `TASKFLOW_WEBADMIN_API_TOKEN` is set. The token
  protects changes and submissions; viewing stays open. There is no
  TLS termination or auth proxy in front of it.
- The console's built-in worker is still enabled, so it also executes tasks;
  run the external worker for scale, not for correctness.

## Scheduler and workers without the console

```bash
docker compose -f deploy/docker-compose.yml up --build
docker compose -f deploy/docker-compose.yml exec worker \
  taskflow --config /etc/taskflow/taskflow.toml task list
```

- **schedules** - creates the database and a demo schedule
  (`reports.generate`, every 10 s), then exits. Repeating it adds nothing.
- **scheduler** - fires due schedules; it executes nothing itself.
- **worker** - two replicas that execute the queued runs.

All of them open one SQLite file on the `taskflow-data` volume. That works
across containers on one host, not across hosts, and SQLite allows one writer
at a time. `--profile backends` also starts Redis and PostgreSQL for your own
application code; the services above do not use them.

For schedules without task arguments, `@schedule()` on the task is enough: the
scheduler stores each one once, however often it starts. The demo task takes an
argument, which the decorator cannot pass, so the check-first step in
`examples/distributed/schedules.py` creates its schedule. If the database was
used by a version that added a copy on every start, see [Copies left by earlier
versions](../guides/scheduling.md#copies-left-by-earlier-versions).

## Environment variables

The console reads `TASKFLOW_WEBADMIN_*` (see
`src/taskflow/webadmin/settings.py`):

| Variable | Default | Purpose |
| --- | --- | --- |
| `TASKFLOW_WEBADMIN_HOST` | `127.0.0.1` (`0.0.0.0` in the image) | Bind address. |
| `TASKFLOW_WEBADMIN_PORT` | `8000` | Bind port. |
| `TASKFLOW_WEBADMIN_DATA_DIR` | `data` (`/data` in the image) | Data directory. |
| `TASKFLOW_WEBADMIN_DATABASE` | `<data_dir>/taskflow.sqlite3` | Explicit SQLite path. |
| `TASKFLOW_WEBADMIN_CORS_ORIGINS` | empty | Comma-separated allowed origins. |
| `TASKFLOW_WEBADMIN_WEB_DIST` | unset (API only) | Built SPA directory. |
| `TASKFLOW_WEBADMIN_TICK_INTERVAL` | `1.0` | Scheduler tick seconds. |
| `TASKFLOW_WEBADMIN_DISPATCH_BATCH_SIZE` | `100` | Max dispatches per tick. |
| `TASKFLOW_WEBADMIN_SCHEDULER` | `true` | Run the scheduler engine. |
| `TASKFLOW_WEBADMIN_TITLE` | `taskflow web console` | API/UI title. |
| `TASKFLOW_WEBADMIN_API_TOKEN` | unset (open) | Bearer token for every change and for submissions. |
| `TASKFLOW_WEBADMIN_ALLOWED_HOSTS` | `localhost` and IP addresses; any name with a token | Comma-separated [host names](../web-console.md#host-names) to answer to. |

The worker/scheduler CLI is configured with `--config taskflow.toml` (or
JSON/YAML). `TASKFLOW_*` environment variables override the file, except for
`backend` and `sqlite_path`, which are read from the file only (see
[cli.md](../cli.md)). Application code that builds the runtime itself reads
them with `SchedulerConfig.from_env()`. A minimal worker config:

```toml
[taskflow]
backend = "sqlite"
sqlite_path = "/data/taskflow.sqlite3"
default_queue = "default"
engine_enabled = false
```

## Health check

The image probes its own endpoint every 30 s:

```bash
python -c "import os, urllib.request; urllib.request.urlopen(
  'http://127.0.0.1:%s/api/health' % os.environ.get('TASKFLOW_WEBADMIN_PORT', '8000'), timeout=3)"
```

`/api/health` returns the version, whether the scheduler is running and the
database path. The compose `worker` overrides the check with
`taskflow version`, since it runs no HTTP server.

## Graceful shutdown

Docker sends `SIGTERM`, then `SIGKILL` after `stop_grace_period`. Workers drain
in-flight tasks on SIGTERM: keep `stop_grace_period` above the longest tolerable
task and `WorkerConfig.drain_grace` below it (compose uses 40 s / 30 s).

## Troubleshooting

- **Container reports `unhealthy`** - check `docker logs <container>`; the most
  common cause is a non-`0.0.0.0` bind address or a port other than the one the
  health check reads (`TASKFLOW_WEBADMIN_PORT`).
- **`permission denied` writing `/data`** - the image runs as uid `10001`.
  Use a named volume (Docker initializes it with the image's ownership) or a
  bind mount owned by that uid (`-u "$(id -u):$(id -g)"` also works).
- **`connection refused` from the host** - publish the port and make sure the
  process listens on `0.0.0.0`, not `127.0.0.1`.
- **`uvicorn is not installed` / `requires the 'web' extra`** - the image was
  built without the `web` extra: rebuild with `TASKFLOW_EXTRAS=web` (the
  default).
- **`404` at `/`** - no SPA is mounted; the image is API-only by default. Build
  `web/` and set `TASKFLOW_WEBADMIN_WEB_DIST`, or use `/api/docs`.
- **Worker exits immediately** - the `--app` module must be importable from the
  working directory (mount it and set `-w`), and `--config` must point at an
  existing file; validate with
  `taskflow --config ... config validate`.
- **`database is locked`** - too many SQLite writers; scale the web console or
  move to a PostgreSQL-backed deployment.
- **401 from the API** - `TASKFLOW_WEBADMIN_API_TOKEN` is set; send
  `Authorization: Bearer <token>`.
- **`400 host_not_allowed`** - without a token the console answers to
  `localhost` and IP addresses only. Add the name you use, such as a proxy's
  public name or the compose service name `web`, to
  `TASKFLOW_WEBADMIN_ALLOWED_HOSTS`.
- **Wrong CPU architecture** - build on the target platform or use
  `docker buildx build --platform linux/amd64,linux/arm64`.

CI builds the image on every pull request (no push) and smoke-tests the
console's `/api/health` endpoint; see the `docker` job in
`.github/workflows/ci.yml`.
