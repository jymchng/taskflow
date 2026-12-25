# taskflow CLI

The `taskflow` command is a thin, dependency-free front end over the
`Scheduler` and `AdminAPI` surfaces. It is implemented with `argparse`
(see [ADR 0005](adr/0005-cli-on-argparse.md)) and ships with the core package.

```bash
taskflow --help
taskflow version
taskflow doctor
```

## Global options

Global options go **before** the subcommand:

| Option | Meaning |
| --- | --- |
| `--version` | Print `taskflow <version>` and exit. |
| `--config PATH`, `-c PATH` | Load `taskflow.toml`, `.json` or `.yaml` configuration. |
| `--json` | Emit machine-readable JSON. Also accepted by read-only/diagnostic subcommands. |
| `--help`, `-h` | Show help, examples and exit codes. |

```bash
taskflow --config taskflow.toml task list --json
taskflow version --json           # {"name": "taskflow", "version": ..., "python": ...}
```

The CLI builds its scheduler from the `backend` in the config file: `memory`
(the default) or `sqlite` (with `sqlite_path`). Any other value is an error and
exits `1`. To use Redis or PostgreSQL, run the `Scheduler` and `Worker` from
application code (see [guides/workers.md](guides/workers.md)).

Configuration precedence, highest first: command flag, `TASKFLOW_*` environment
variable, `--config` file, built-in default. It applies to every command that
builds a scheduler. Any `SchedulerConfig` field can be set as
`TASKFLOW_<FIELD>` (`TASKFLOW_DEFAULT_QUEUE`, `TASKFLOW_TICK_INTERVAL`);
`backend` and `sqlite_path` are read from the file only: these commands print a
`warning:` on stderr when `TASKFLOW_BACKEND` or `TASKFLOW_SQLITE_PATH` is set.
An invalid value, or an unknown key in `[taskflow]` or `[taskflow.worker]`,
exits `1`. `--config` must precede the subcommand, except for `doctor`,
`web serve` and `notify`, which also accept it after.

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Success (or a healthy `doctor`). |
| `1` | Operational error: bad config, unreachable backend, unknown id, failed check. |
| `2` | Usage error: bad arguments, unknown command, destructive command without `--yes`. |
| `3` | `worker start` or `scheduler start` stopped, but task code that could not be cancelled was still running and was cut off. Its unfinished tasks were requeued. |
| `130` | Interrupted with Ctrl+C. `worker start`, `scheduler start` and `web serve` shut down gracefully instead and exit `0`. |

Expected errors print a single `error:` line and, when a next step is known, a
`hint:` line to stderr. No traceback is shown for user errors. Set
`TASKFLOW_DEBUG=1` to see the full traceback when reporting a bug.

```text
$ taskflow task list --status bogus
error: 'bogus' is not a valid TaskState
hint: invalid value; see `taskflow <command> --help` for accepted values
```

## Commands

Every command group requires an action (`taskflow task --help` lists them).

### `version`, `doctor`

- `taskflow version [--json]` prints the package version.
- `taskflow doctor [--json] [--config PATH]` checks the local install and
  exits `0` when the core is healthy, `1` on hard failures.

`doctor` checks:

| Check | Kind | Hint when it fails |
| --- | --- | --- |
| Python >= 3.12 | hard failure | Upgrade the interpreter. |
| taskflow version | information | — |
| `croniter` | optional | `pip install 'aiotaskflow[cron]'` |
| `redis` | optional | `pip install 'aiotaskflow[redis]'` |
| `psycopg` | optional | `pip install 'aiotaskflow[postgres]'` |
| `pydantic` | optional | `pip install 'aiotaskflow[pydantic]'` |
| `yaml` (PyYAML) | optional | `pip install 'aiotaskflow[yaml]'` |
| `prometheus_client` | optional | `pip install 'aiotaskflow[metrics]'` |
| `opentelemetry` | optional | `pip install 'aiotaskflow[tracing]'` |
| `fastapi` | optional | `pip install 'aiotaskflow[web]'` |
| `uvicorn` | optional | `pip install 'aiotaskflow[web]'` |
| Config file (when `--config` is given) and `TASKFLOW_*` variables | hard failure | Fix the file or variable, then `taskflow --config PATH config show`. |

Missing optional integrations never fail the command; the summary lists them.
It checks only what the package actually exposes (imports and configuration),
not remote services.

```bash
taskflow doctor
taskflow doctor --config taskflow.toml --json
```

### `worker start`

```bash
taskflow worker start --app myapp.tasks --queues default,reports --concurrency 8
```

- `--app MODULE` imports a module with `@task()` definitions (must be
  importable from the working directory or `PYTHONPATH`).
- `--queues` is a comma-separated list (default: the configured worker queues,
  else `default_queue`).
- `--concurrency` overrides the configured worker concurrency.

Every worker setting can also come from the environment or the file:

| `[taskflow.worker]` key | Environment variable | Default |
| --- | --- | --- |
| `queues` | `TASKFLOW_WORKER_QUEUES` (comma-separated) | `default_queue` |
| `concurrency` | `TASKFLOW_WORKER_CONCURRENCY` | `10` |
| `lease_seconds` | `TASKFLOW_WORKER_LEASE_SECONDS` | `300` |
| `heartbeat_interval` | `TASKFLOW_WORKER_HEARTBEAT_INTERVAL` | `worker_heartbeat_timeout / 4` (`30`) |
| `poll_timeout` | `TASKFLOW_WORKER_POLL_TIMEOUT` | `1` |
| `drain_grace` | `TASKFLOW_WORKER_DRAIN_GRACE` | `30` |
| `name` | `TASKFLOW_WORKER_NAME` | generated; must be unique per worker |
| `adaptive_concurrency` | `TASKFLOW_WORKER_ADAPTIVE_CONCURRENCY` | `false` |
| `min_concurrency` | `TASKFLOW_WORKER_MIN_CONCURRENCY` | `1` |
| `max_concurrency` | `TASKFLOW_WORKER_MAX_CONCURRENCY` | `64` |
| `target_latency` | `TASKFLOW_WORKER_TARGET_LATENCY` | `0.25` |

In the file, `[taskflow.worker]` wins over the equivalent `worker_*` key of
`[taskflow]`, such as `worker_concurrency`.

### `scheduler start`

```bash
taskflow scheduler start --app myapp.tasks
```

Runs the scheduler until Ctrl+C, then drains with a grace period.

### `web serve`

```bash
taskflow web serve                          # http://127.0.0.1:8000
taskflow web serve --host 0.0.0.0 --port 9000
```

Starts the web console (the FastAPI app in `taskflow.webadmin`) with uvicorn,
the same service `python -m taskflow.webadmin` runs. It requires the `web`
extra; without it the command prints an `error:`/`hint:` pair and exits `1`.

- `--host` binds the server (default `TASKFLOW_WEBADMIN_HOST`, then
  `127.0.0.1`).
- `--port` binds the server (default `TASKFLOW_WEBADMIN_PORT`, then `8000`).
- `--config PATH` is accepted for parity with the global option; the console
  itself reads its settings from `TASKFLOW_WEBADMIN_*` environment variables
  (see [web-console.md](web-console.md)).

The command runs until Ctrl+C, so it does not support `--json`. Remote clients
can then submit work with `taskflow remote` (see below).

### `task`

| Command | Purpose |
| --- | --- |
| `task list [--status S] [--name N] [--queue Q] [--limit N]` | List invocations. |
| `task inspect TASK_ID` | Show one invocation and its execution count. |
| `task cancel TASK_ID` | Cancel an invocation that has not started. Exits `1` and says why if it is running or finished: only the process that runs a task can stop it. |
| `task retry TASK_ID` | Re-enqueue a failed invocation. |
| `task history TASK_ID [--limit N]` | Show attempts. |

```bash
taskflow task list --status failed --json
taskflow task inspect 0b0f...c1
```

### `queue`

```bash
taskflow queue list
taskflow queue inspect default --json
taskflow queue purge default
```

### `schedule`

| Command | Purpose |
| --- | --- |
| `schedule list [--status S]` | List schedules. |
| `schedule pause ID` / `schedule resume ID` | Pause or resume. |
| `schedule disable ID` / `schedule enable ID` | Same, modelled as disable/enable. |
| `schedule delete ID --yes` | Delete (requires `--yes`). |
| `schedule preview ID [--occurrences N]` | Show upcoming fire times without dispatching. |
| `schedule clone ID` | Duplicate a schedule. |
| `schedule recalc ID` | Recompute the next run time. |

### `workflow`

```bash
taskflow workflow list --status running
taskflow workflow inspect WORKFLOW_ID
taskflow workflow graph WORKFLOW_ID          # ASCII DAG; --json for nodes and edges
taskflow workflow cancel WORKFLOW_ID
taskflow workflow retry WORKFLOW_ID --app myapp.tasks
```

`workflow retry` enqueues the failed steps again, so it needs `--app`, the
module that defines their tasks. Without it the command exits `1` and leaves
the workflow as it was.

`workflow inspect` shows workflow inputs, mapped items and event payloads as `***`.
Arguments of steps and compensations are hidden too, unless `--app` names the
module that defines their tasks; then only the sensitive ones are.

### `dead-letter`

```bash
taskflow dead-letter list --limit 50
taskflow dead-letter inspect DEAD_LETTER_ID
taskflow dead-letter retry DEAD_LETTER_ID
taskflow dead-letter archive DEAD_LETTER_ID
taskflow dead-letter discard DEAD_LETTER_ID --yes
taskflow dead-letter export --json
```

`inspect` and `export` show sensitive arguments as `***`. Pass `--app`, the module
that defines the task: without it the CLI cannot know which arguments are
sensitive, and hides them all.

### `diagnose`

Read-only report of stalled tasks, expired leases, unpublished outbox
records, unhealthy workers and queue backlogs.

```bash
taskflow diagnose
taskflow diagnose --json
```

### `audit`, `events`

```bash
taskflow audit list --action-filter task.retry --limit 50
taskflow events list --type task.failed --dead
taskflow events replay --type task.failed --dry-run --app myapp.tasks
```

`events replay` calls the event handlers in the `--app` module. Without `--app`
there are no handlers, so nothing is delivered.

### `config`

```bash
taskflow config show --json
taskflow config validate --json      # {"valid": true}
taskflow --config taskflow.toml config validate
```

### `notify`

```bash
taskflow notify channels                    # configured channels + routing
taskflow notify channels --json
taskflow notify test --channel discord
taskflow notify test --channel email --config taskflow.toml
taskflow notify test --channel telegram --json
```

Reads `TASKFLOW_NOTIFY_*` environment variables and/or a `[notifications]`
section from `--config`. `notify channels` never contacts a provider;
`notify test` exits `1` when the channel is not configured or delivery fails.
See [notifications.md](notifications.md).

### `backend`

```bash
taskflow backend health --json       # exit 1 when unhealthy
taskflow backend capabilities --json
```

### `remote`

Talks to a running `taskflow.webadmin` service over HTTP (see
[remote-submission.md](remote-submission.md)). `--url` and `--token` default to
`TASKFLOW_REMOTE_URL` and `TASKFLOW_REMOTE_TOKEN`.

```bash
taskflow remote submit reports.nightly --url http://127.0.0.1:8000 \
  --arg 2026-12-21 --kwargs-json '{"format": "pdf"}' \
  --queue reports --priority 5 --idempotency-key nightly-2026-12-21

taskflow remote status inv_123 --url http://127.0.0.1:8000
taskflow remote list --url http://127.0.0.1:8000 --status failed --task reports.nightly --json
taskflow remote cancel inv_123 --url http://127.0.0.1:8000
```

Each `--arg` is parsed as JSON when valid (numbers, booleans, objects) and
kept as a string otherwise. `remote cancel` prints the updated submission
(status `cancelled`, or `running` when it was only asked to stop); cancelling a
submission that finished, or runs in another process than the service, exits `1`
with the service's hint. Exit code `1` covers HTTP errors (unknown
task, bad arguments, unreachable service, not cancellable), `2` covers usage
errors.

### `plugins`

```bash
taskflow plugins --json
```

Lists extensions installed under the `taskflow.plugins` entry-point group.
Each row shows `name`, `version`, `taskflow_versions`, `capabilities`,
`module` and `error`; a broken extension is reported with `error` set instead
of failing the command. See
[Extensions and plugins](guides/plugins.md) for authoring, loading and the
JSON shape.

## Machine-readable output

`--json` prints one JSON document to stdout (`default=str` for dates and
enums), so it can be piped into `jq` or consumed by scripts. Errors still go
to stderr, keeping stdout valid JSON:

```bash
taskflow task list --json | jq '.[].status'
taskflow doctor --json | jq '.healthy'
```
