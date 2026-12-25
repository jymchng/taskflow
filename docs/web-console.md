# Web console backend

The `taskflow.webadmin` package is the FastAPI backend for the taskflow web
console. It exposes a JSON admin API under `/api`, drives a **real
`Scheduler`** backed by SQLite, and serves the built single-page console from
the same process in production.

The web stack is optional: the zero-dependency core is unchanged and nothing
in `taskflow.webadmin` is imported unless you use it.

```bash
pip install -e ".[web]"      # fastapi + uvicorn[standard]
python -m taskflow.webadmin # http://127.0.0.1:8000 (API docs at /api/docs)
taskflow web serve          # same server, launched from the CLI
```

## Architecture

```
Browser
   │
   ▼
FastAPI app (taskflow.webadmin)
   ├── /api/*  ──►  WebAdminService
   │                   ├── Scheduler (engine + built-in worker)
   │                   │     ├── registry  (task definitions)
   │                   │     ├── engine    (claims due schedules, fires runs)
   │                   │     └── worker    (executes queued invocations)
   │                   └── SQLiteQueue / SQLitePersistence /
   │                         SQLiteResultStore / SQLiteCoordination
   │                         (one file: <data_dir>/taskflow.sqlite3)
   ├── /assets/*  ──► StaticFiles(web/dist/assets)
   └── /*         ──► SPA fallback (web/dist/index.html)
```

Schedules created through the API are ordinary persisted taskflow schedules,
so the engine fires them like any other schedule. Every fire creates a task
invocation, which the console calls a **run**.

### Package layout

| File | Contents |
|---|---|
| `__init__.py` | `create_app()` factory, error handlers, SPA fallback |
| `settings.py` | `Settings` (environment configuration, data directory) |
| `schemas.py` | Pydantic request/response models and trigger shapes |
| `service.py` | `WebAdminService`: Scheduler wiring plus API operations |
| `routes.py` | FastAPI router for every `/api` endpoint |
| `tasks.py` | Bundled `ping` demo task |
| `__main__.py` | uvicorn entry point |

## Configuration

Every setting can be passed to `Settings(...)` or set through an environment
variable:

| Setting | Environment variable | Default |
|---|---|---|
| Data directory | `TASKFLOW_WEBADMIN_DATA_DIR` | `data` |
| SQLite database | `TASKFLOW_WEBADMIN_DATABASE` | `<data_dir>/taskflow.sqlite3` |
| Bind host | `TASKFLOW_WEBADMIN_HOST` | `127.0.0.1` |
| Bind port | `TASKFLOW_WEBADMIN_PORT` | `8000` |
| CORS origins (comma separated) | `TASKFLOW_WEBADMIN_CORS_ORIGINS` | none (same origin) |
| Built SPA directory | `TASKFLOW_WEBADMIN_WEB_DIST` | none (API only) |
| Scheduler tick interval | `TASKFLOW_WEBADMIN_TICK_INTERVAL` | `1.0` |
| Dispatch batch size (schedules per tick) | `TASKFLOW_WEBADMIN_DISPATCH_BATCH_SIZE` | `100` |
| Start the scheduler | `TASKFLOW_WEBADMIN_SCHEDULER` | `true` |
| OpenAPI title | `TASKFLOW_WEBADMIN_TITLE` | `taskflow web console` |
| API token for changes and submissions | `TASKFLOW_WEBADMIN_API_TOKEN` | none (open access) |
| Allowed host names (comma separated) | `TASKFLOW_WEBADMIN_ALLOWED_HOSTS` | see [Host names](#host-names) |

The data directory and database parent are created on startup.

`tick_interval` (seconds between scheduler ticks) and `dispatch_batch_size`
(due schedules claimed per tick) are validated when the service starts: both
must be positive integers/floats, otherwise `Settings(...)`/the process raises
before serving traffic.

## Running

```bash
# from an installed package
python -m taskflow.webadmin

# or through the taskflow CLI (same server; --host/--port override the bind address)
taskflow web serve --host 127.0.0.1 --port 8000

# or with uvicorn directly (factory)
uvicorn --factory taskflow.webadmin:create_app --host 127.0.0.1 --port 8000
```

In development the frontend dev server usually proxies `/api` here; in
production build the SPA and point the service at it:

```bash
npm --prefix web run build          # writes web/dist
TASKFLOW_WEBADMIN_WEB_DIST=web/dist python -m taskflow.webadmin
```

When `web/dist/index.html` exists, every non-`/api` route falls back to it
(client-side routing), `/assets` is served by `StaticFiles`, and other files in
the directory are served as-is. Without a build, non-API routes return the JSON
error envelope with a hint.

### Registering your tasks

The standalone service registers a `ping` demo task so the console works out
of the box. Embedding applications pass their own decorated tasks:

```python
from taskflow import task
from taskflow.webadmin import create_app

@task(name="reports.nightly", description="Build the nightly report")
async def nightly_report() -> str:
    return "ok"

app = create_app(tasks=[nightly_report])
```

`create_app(settings=..., scheduler=..., service=...)` also accepts an existing
`Scheduler` or `WebAdminService` for embedding; the app owns their
start/stop lifecycle for the duration of its lifespan. In tests without an API
token, use `TestClient(app, base_url="http://localhost")`: the console refuses
the client's default host name, `testserver` (see [Host names](#host-names)).

## API

All endpoints are JSON under `/api`. Interactive docs: `/api/docs`,
OpenAPI document: `/api/openapi.json`.

| Method | Path | Description |
|---|---|---|
| GET | `/api/health` | `{status, version, scheduler_running, database}` |
| GET | `/api/tasks` | Registered task definitions `[{name, queue, description?}]` |
| GET | `/api/workers` | Live worker pool metrics (concurrency, counters, depth, p95) |
| GET | `/api/schedules?limit=&offset=` | One page of schedules, soonest fire first |
| POST | `/api/schedules` | Create a schedule (`201`) |
| GET | `/api/schedules/{id}` | One schedule |
| PATCH | `/api/schedules/{id}` | Update trigger/queue/description/limits/enabled; a paused schedule stays paused unless `enabled` is `true` |
| DELETE | `/api/schedules/{id}` | Delete (`204`) |
| POST | `/api/schedules/{id}/pause` | Pause |
| POST | `/api/schedules/{id}/resume` | Resume from the next fire that is still ahead |
| POST | `/api/schedules/{id}/run-now` | Dispatch immediately (`202`, returns the run) |
| GET | `/api/runs?schedule_id=&status=&limit=&offset=` | One page of runs, newest first |
| GET | `/api/runs/{id}` | One run, enriched with its latest execution |
| GET | `/api/workflows?status=&limit=&offset=` | One page of workflow executions, newest first |
| GET | `/api/workflows/{id}` | One workflow with its per-step state map |
| GET | `/api/workflows/{id}/graph` | Serializable workflow DAG (nodes, edges, statuses) |
| GET | `/api/stats` | Schedule/run counters and upcoming fires |
| POST | `/api/submissions` | Submit a task remotely (`201`; see [remote-submission.md](remote-submission.md)) |
| GET | `/api/submissions?status=&task=&limit=&offset=` | Recent submissions, newest first |
| GET | `/api/submissions/{id}` | One submission with result/error and timestamps |
| DELETE | `/api/submissions/{id}` | Cancel a submission that has not started, or ask one running in this process to stop |
| GET | `/api/scheduler` | Engine counters, tick timing and effective tuning knobs |
| GET | `/api/scheduler/next-runs?occurrences=&limit=` | Next N fire times per schedule (debug preview) |

### Pagination

`GET /api/schedules`, `GET /api/runs` and `GET /api/workflows` are
paginated. All accept `limit` (`1..500`, default `50`) and `offset` (default
`0`) and return one envelope:

```json
{
  "data": [ ... ],
  "meta": {"limit": 50, "offset": 0, "total": 123}
}
```

`meta.total` is the number of matching records before pagination (after the
`schedule_id`/`status` filters for runs and the `status` filter for
workflows). Out-of-range or non-numeric values return the standard error
envelope with code `validation_error`. The remaining endpoints (`/api/tasks`,
`/api/stats`, single-resource routes) keep their existing shapes.

### Input bounds

Values outside these ranges, including `NaN` and infinities, return `422` with
code `validation_error`. The numeric bounds are also in the OpenAPI document.

| Input | Range | Limit it comes from |
|---|---|---|
| `offset` | `0` to `2^63 - 1` | 64-bit SQL `OFFSET` |
| `priority` | `-2^31` to `2^31 - 1` | PostgreSQL `INTEGER` column |
| `max_runs` | `1` to `2^31 - 1` | PostgreSQL `INTEGER` column |
| `delay` (seconds) | `0` to `250000000000` | dates end in year 9999 |
| interval `seconds` | `0.000001` to `250000000000` | microsecond resolution; year 9999 |
| `run_at` | years 1 to 9999 in UTC | Python `datetime` range |

A `queue` must match `^[A-Za-z0-9_.-]{1,100}$` when creating or updating a
schedule and when submitting a task; anything else, including an empty string,
returns `422` with code `validation_error`. Omit it (or send `null`) for the
default queue, or to keep the current one on update. A schedule stored earlier
with an invalid name can still be read, paused and given a valid queue.

A combination that computes a date past year 9999 returns `422` with code
`invalid_trigger`.


Schedules, runs and submissions have an `arguments_error` field. It is `null`
unless this process cannot read the stored task arguments, for example because
the application code is not installed next to the console. The detail views show
it with what to do. Workers that can import the class still run the task.

### Typed TypeScript client

The OpenAPI document is the single source of truth for the web console's API
types. `web/openapi.json` and `web/src/api/schema.d.ts` are committed so the
web build needs no Python toolchain; regenerate both when the API changes:

```bash
python scripts/export_openapi.py   # FastAPI app -> web/openapi.json
cd web && npm run generate:api     # openapi-typescript -> src/api/schema.d.ts
```

`web/src/types/api.ts` re-exports the generated schemas (the submission types
are derived directly from `SubmissionInfo`, `SubmissionCreate` and the
`GET /api/submissions` query parameters) and `web/src/lib/api.ts` is the thin
typed fetch client the console uses, so a backend contract change becomes a
TypeScript error instead of a runtime surprise.

### Worker pool metrics

`GET /api/workers` returns one entry per running worker pool (the console's
built-in worker), or `[]` when the scheduler is not running:

```json
[
  {
    "worker_id": "wrk_host_1234_ab12cd34",
    "state": "running",
    "queues": ["default"],
    "concurrency": 10,
    "active": 2,
    "claimed": 128,
    "executed": 126,
    "failed": 1,
    "queue_depth": 3,
    "queue_depths": {"default": 3},
    "p95_latency_ms": 12.4,
    "adaptive": {
      "enabled": true,
      "limit": 10,
      "min_concurrency": 2,
      "max_concurrency": 32,
      "target_latency_ms": 250.0,
      "p95_latency_ms": 12.4,
      "samples": 20,
      "increases": 3,
      "decreases": 1,
      "errors": 0,
      "last_reason": "latency_within_target"
    }
  }
]
```

- `concurrency` is the **current** limit (it moves when adaptive concurrency
  is on), `active` the tasks executing right now.
- `claimed` counts messages claimed from the queue; `executed` counts attempts
  that reached a local outcome (success, retry, cancellation or failure);
  `failed` counts terminal failures (a timed-out attempt is included there).
- `queue_depth` (and per-queue `queue_depths`) is the backend's pending count:
  ready + delayed + in-flight messages.
- `p95_latency_ms` is the 95th percentile of the recent per-task processing
  latency window; `adaptive` carries the controller's bounds, target and
  adjustment counters. With adaptive concurrency disabled the metrics are
  still collected and `adaptive.enabled` is `false`.

### Schedule object

```json
{
  "id": "sch_...",
  "task_name": "ping",
  "trigger": {"kind": "cron", "expr": "*/5 * * * *", "timezone": "UTC"},
  "enabled": true,
  "status": "active",
  "next_fire_at": "2026-12-21T17:30:00Z",
  "created_at": "2026-12-21T17:15:00Z",
  "updated_at": "2026-12-21T17:15:00Z",
  "queue": "default",
  "description": null,
  "stats": {"run_count": 0, "last_fire_at": null}
}
```

`enabled` is `status == "active"`; `status` is included so paused, disabled
and completed schedules are distinguishable. `stats.run_count` and
`stats.last_fire_at` come from the persisted schedule record.

### Trigger shapes

Create and update requests use the console vocabulary:

```json
{"kind": "cron", "expr": "*/5 * * * *", "timezone": "UTC"}
{"kind": "interval", "seconds": 60}
{"kind": "once", "run_at": "2026-12-31T23:00:00Z"}
```

`interval` also accepts `fixed_rate` (default `true`). Responses normalize the
same three kinds from the persisted spec. Schedules created elsewhere with
other taskflow trigger types (calendar, composite, event) are passed through
with `kind` equal to the stored type and their raw fields, rather than being
invented or dropped.

### Run object

```json
{
  "id": "inv_...",
  "schedule_id": "sch_...",
  "task_name": "ping",
  "status": "succeeded",
  "started_at": "2026-12-21T17:16:00Z",
  "finished_at": "2026-12-21T17:16:00Z",
  "duration_ms": 12,
  "error": null,
  "queue": "default",
  "attempts": 1
}
```

### Scheduler introspection

`GET /api/scheduler` reports the engine's cumulative counters, per-tick timing
and the tuning knobs in effect:

```json
{
  "running": true,
  "tick_interval": 1.0,
  "dispatch_batch_size": 100,
  "counters": {
    "ticks": 42,
    "ticks_failed": 0,
    "due_schedules": 7,
    "fires_dispatched": 7,
    "schedules_processed": 7,
    "late_fires": 2,
    "misfires": 1,
    "overlap_deferrals": 0,
    "overlap_skips": 1,
    "stale_revisions": 0,
    "leases_recovered": 0,
    "lost_workers_detected": 0,
    "skipped_by_reason": {"misfire:fire_once": 1, "overlap:forbid": 1},
    "late_by_policy": {"fire_once": 2}
  },
  "tick_timing": {"last_ms": 3.1, "avg_ms": 2.8, "max_ms": 9.4},
  "last_tick": {
    "at": "2026-12-21T17:30:00Z",
    "duration_ms": 3.1,
    "due": 1,
    "dispatched": 1,
    "skipped": 0,
    "deferred": 0,
    "stale": 0
  }
}
```

Counters are cumulative since the engine started. `skipped_by_reason` groups
non-dispatched fires by cause (`misfire:<policy>`, `overlap:<policy>`,
`overlap_defer:<policy>`, `stale_revision`) and `late_by_policy` counts fires
dispatched after their fire time. When the scheduler is disabled, `counters`,
`tick_timing` and `last_tick` are `null`.

`GET /api/scheduler/next-runs` previews the next `occurrences` (1..50, default
5) fire times of each schedule without dispatching anything, for the first
`limit` schedules (1..500, default 50):

```json
{
  "generated_at": "2026-12-21T17:30:00Z",
  "occurrences": 3,
  "schedules": [
    {
      "schedule_id": "sch_...",
      "task_name": "ping",
      "status": "active",
      "next_fire_at": "2026-12-21T17:30:05Z",
      "upcoming": ["2026-12-21T17:30:05Z", "2026-12-21T17:31:05Z", "2026-12-21T17:32:05Z"]
    }
  ]
}
```

This is a debug view: completed schedules report no upcoming times, and a
schedule whose persisted trigger cannot be evaluated is listed with an empty
`upcoming` list (the failure is logged, never fatal to the whole request).
Without a running scheduler it returns `409 scheduler_not_running`.

#### Structured tick logs

The engine writes exactly one structured line per tick, never one per task.
Ticks that did work log at `INFO`; idle ticks log at `DEBUG`, so a quiet
scheduler is silent at the default level:

```
scheduler tick #42 dispatched duration_ms=3.120 due=1 dispatched=1 skipped=0 deferred=0 stale=0
```

With `configure_logging(structured=True)` from `taskflow.observability` the
same line carries a `scheduler_tick` object with `tick`, `outcome`
(`idle|dispatched|deferred|skipped|error`), `duration_ms`, `due`, `dispatched`,
`skipped`, `deferred`, `stale` and `failed`.

### Errors

Every failure uses one envelope with an appropriate HTTP status:

```json
{"error": {"code": "schedule_not_found", "message": "schedule 'sch_x' does not exist", "hint": "GET /api/schedules lists existing schedules"}}
```

| Status | Codes |
|---|---|
| 404 | `schedule_not_found`, `run_not_found`, `workflow_not_found`, `task_not_found`, `not_found` |
| 405 | `method_not_allowed` |
| 409 | `task_not_registered`, `scheduler_not_running` |
| 413 | `payload_too_large` (the request body, see below) |
| 422 | `validation_error`, `unknown_task`, `invalid_trigger`, `invalid_status`, `payload_too_large` |
| 500 | `internal_error` |

Every non-2xx JSON response uses this envelope, including FastAPI request
validation errors (bad query parameters, malformed or invalid bodies) and
framework errors such as unknown routes or wrong HTTP methods.

A request body may be up to three times `payload_max_bytes` plus 64 KiB, about
3 MB by default. The server refuses a larger one without reading it to the end.

## Where the data comes from (honest adaptations)

- **Schedules** are `ScheduleRecord` rows owned by the Scheduler. `next_fire_at`
  is `next_run_at`, `enabled` is derived from `ScheduleStatus.ACTIVE`.
- **Runs** are task invocations. `id`, `task_name`, `status`, `started_at`,
  `finished_at`, `error` (last error) and `attempts` come from the invocation;
  `duration_ms` and a precise error come from its latest execution attempt when
  one exists. One-shot schedules pre-create their invocation, and taskflow's
  fire path does not copy `schedule_id` onto it, so the API recovers the link
  from `ScheduleRecord.options["invocation_id"]` when `schedule_id` is absent.
- **`run-now`** dispatches through the same invocation/dispatch path the
  scheduling engine uses for a due fire, because `Scheduler` has no public
  "fire this schedule now" method. The invocation is attributed to the
  schedule and the action is written to the audit log.
- The service is intentionally single-user. Its one shared token protects
  changes, not viewing (see [API token](#api-token)). Deploy it behind your own
  auth proxy if it is exposed beyond localhost.

## API token

Without `TASKFLOW_WEBADMIN_API_TOKEN` the whole API is open. The server warns at
startup when it then listens on more than the local machine, as the Docker image
does (`TASKFLOW_WEBADMIN_HOST=0.0.0.0`). With a token:

| Request | Token |
|---|---|
| Any method other than `GET`, `HEAD` and `OPTIONS` under `/api`: create, edit, delete, pause, resume and run schedules, submit and cancel tasks | required |
| `GET /api/submissions` and `GET /api/submissions/{id}` | required |
| Every other `GET`: schedules, runs, workflows, tasks, workers, stats, health | open |

Send it as `Authorization: Bearer <token>` or `X-API-Key: <token>`:

```bash
curl -X POST "http://127.0.0.1:8000/api/schedules/$ID/pause" \
  -H "Authorization: Bearer $TASKFLOW_WEBADMIN_API_TOKEN"
```

A missing token is `401 authentication_required`, a wrong one
`403 invalid_token`. Both are answered before the request body is read, and
nothing is changed. The rule follows the HTTP method, so it also covers
endpoints added later, including your own under `/api`.

Viewing includes runs that came from submissions, with their task name, status
and error text. Task arguments and results are not shown there.

In the console, save the token under Settings. An action refused without it
says so and links there; a half-filled form keeps its input meanwhile.

## Host names

A website can point its own domain at `127.0.0.1` (DNS rebinding) and so reach a
console that listens on your machine only. The console therefore checks the host
name each request is addressed to:

| Configuration | Accepted besides `localhost`, `*.localhost` and IP addresses |
|---|---|
| no API token (default) | nothing |
| API token set | any name |
| `TASKFLOW_WEBADMIN_ALLOWED_HOSTS` set, with or without a token | the listed names |
| `TASKFLOW_WEBADMIN_ALLOWED_HOSTS=*` | any name: the check is off |

Anything else gets `400 host_not_allowed`. Set the names that people and
programs use to reach the console, without scheme or port. `*.example.com`
covers every name below `example.com`, but not `example.com` itself:

```bash
TASKFLOW_WEBADMIN_ALLOWED_HOSTS=console.example.com,web taskflow web serve
```

- **Reverse proxy:** list the public name if the proxy passes it on, as Caddy
  and Traefik do. nginx sends the name in `proxy_pass` instead, unless you set
  `proxy_set_header Host $host`. `X-Forwarded-Host` is not read.
- **Docker and Kubernetes:** list the service name, such as `web`, if other
  containers call `http://web:8000`. Health checks on an IP address need nothing.
- **With a token,** a website could still view what needs no token. Set the
  names to prevent that too.

## Development

```bash
uv venv && uv pip install -e ".[dev]"   # includes fastapi, uvicorn, httpx
pytest tests/webadmin -q                # API + SPA tests (TestClient)
ruff check src tests                   # lint
mypy src/taskflow                       # types
```

Tests live in `tests/webadmin/` and cover health, task listing, schedule CRUD,
trigger validation, pause/resume, run-now execution, failure recording, run
filters, list pagination, the served OpenAPI document, 404/405/validation/500
envelopes and SPA fallback. They use FastAPI's `TestClient` with a temporary
SQLite database per test and a fast scheduler tick, so no external services are
required.

The React console under `web/` is tested separately with Vitest and Testing
Library in a jsdom environment:

```bash
cd web
npm ci
npm test             # vitest run (also runs in CI's web job)
npm run test:watch   # re-run changed tests while developing
npm run typecheck    # tsc --noEmit
npm run build        # typecheck + production build
```

Test files sit next to the code as `src/**/*.test.ts(x)` (setup in
`src/test/setup.ts`). They cover the shared status mapping, the typed API
client's error envelope and query serialization, and shared UI components such
as `ErrorState`, `EmptyState` and `RunStatusBadge`. Test dependencies are
dev-only, so they do not change the production bundle.

## Deployment

- One process is enough: uvicorn serves the API, the scheduler engine, the
  built-in worker and the SPA. Keep SQLite on a local disk (not NFS).
- For multiple app processes sharing one SQLite file, the engine's atomic
  schedule claims keep fires from duplicating, but one process is the
  documented default.
- Set CORS origins only when the frontend is served from another origin.
- Back up the SQLite file like any other database; all console state
  (schedules and runs) lives there.

### Caching and compression

The console sets explicit cache policies so a deploy is picked up at once
without re-downloading bundles that did not change:

- `/assets/*` files are content-hashed by Vite, so they are served with
  `Cache-Control: public, max-age=31536000, immutable`. A rebuild changes the
  filename, so a URL's bytes never change and browsers skip revalidation.
- `index.html` (served at `/` and as the SPA fallback for deep routes) uses
  `Cache-Control: no-cache`: browsers may keep it but must revalidate every
  load. The `ETag` makes an unchanged shell a cheap `304`, while a rebuilt one
  is fetched immediately.
- Responses of 1 KiB or more are gzipped when the client sends
  `Accept-Encoding: gzip` (Starlette's `GZipMiddleware`), covering API JSON and
  text assets. If a reverse proxy in front also compresses, disable one side to
  avoid doing the work twice.

Static files other than `index.html` served through the SPA fallback keep
Starlette's default (revalidating) behaviour; only hashed `/assets` files get
the immutable policy.
