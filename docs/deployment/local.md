# Deployment: local development

## In-memory (fastest loop)

```bash
pip install -e .                  # from a checkout
python -m examples.basic.basic    # or paste the quick start from README
```

## SQLite (persistent, restart-safe)

1. Write `taskflow.toml`:

```toml
[taskflow]
backend = "sqlite"
sqlite_path = "dev.sqlite3"
tick_interval = 0.5

[taskflow.worker]
concurrency = 4
```

2. Enqueue from your application process (registering `myapp.tasks`), then run:

```bash
taskflow --config taskflow.toml worker start --app myapp.tasks --queues default
```

3. Inspect:

```bash
taskflow --config taskflow.toml task list --json
taskflow --config taskflow.toml queue inspect default
taskflow --config taskflow.toml backend health
```

## Environment variables

Any scalar `SchedulerConfig` field, and any worker setting as
`TASKFLOW_WORKER_<SETTING>`, can be overridden:
`TASKFLOW_DEFAULT_QUEUE=reports TASKFLOW_WORKER_CONCURRENCY=8 taskflow worker start ...`
(built-in default < config file < environment < command flag; see
[cli.md](../cli.md)).

## Reload loop tips

- Use `MemoryQueue` for unit-test-like runs, SQLite when testing restarts.
- Kill workers with SIGTERM to exercise graceful shutdown on every iteration.
- Keep `tick_interval` small (0.2–0.5) locally for snappy schedules.

## Web console locally

```bash
pip install -e ".[web]"
taskflow web serve                          # API + built-in worker on :8000
# or: python -m taskflow.webadmin

cd web && npm install && npm run dev        # Vite dev server on :5173, proxies /api
```

For a single production-style process build the SPA and point the service at
it:

```bash
cd web && npm run build
TASKFLOW_WEBADMIN_WEB_DIST=web/dist taskflow web serve
```

See [../web-console.md](../web-console.md) for settings and endpoints, and
[../remote-submission.md](../remote-submission.md) for submitting tasks over
HTTP.
