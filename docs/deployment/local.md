# Deployment: local development

## In-memory (fastest loop)

```bash
pip install taskflow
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

Any scalar `SchedulerConfig` field can be overridden:
`TASKFLOW_DEFAULT_QUEUE=reports TASKFLOW_WORKER_CONCURRENCY=8 taskflow worker start ...`
(config file < env < explicit code, see docs/architecture — configuration precedence).

## Reload loop tips

- Use `MemoryQueue` for unit-test-like runs, SQLite when testing restarts.
- Kill workers with SIGTERM to exercise graceful shutdown on every iteration.
- Keep `tick_interval` small (0.2–0.5) locally for snappy schedules.
