# Remote task submission

The web console backend (`taskflow.webadmin`) can accept task submissions over
HTTP, so a producer does not need the taskflow package in-process, a database
handle, or a worker role: it POSTs a task name and arguments, and the console's
scheduler dispatches the invocation onto the same queue and backend its workers
consume.

This page covers the HTTP API, authentication, the `taskflow.remote` Python
client, the `taskflow remote` CLI and the deployment topologies that make sense.

## Architecture

```
 submitter (curl / RemoteClient / CLI)
        │  POST /api/submissions  {task_name, args, kwargs, queue, priority, delay}
        ▼
 taskflow.webadmin (FastAPI)
        ├── token auth (TASKFLOW_WEBADMIN_API_TOKEN, constant-time compare)
        ├── registry + signature validation
        └── Scheduler.enqueue(...)
                │
                ▼
        shared queue + persistence + result store
        (SQLite file | Redis | PostgreSQL)
                │
                ▼
        workers  ──►  execute  ──►  result store
                                      ▲
        submitter polls GET /api/submissions/{id} ──┘
```

A submission **is** a task invocation: the API adds no parallel state table, so
`id` (the submission id) currently equals `invocation_id`. That keeps existing
taskflow inspection (`taskflow task inspect <id>`), persistence, retries and
idempotency working unchanged, and means no migration is required. If a future
version needs submission-specific metadata the two ids can diverge without
changing the response shape.

### What the service does with a submission

1. **Authenticate** the request (when a token is configured).
2. **Resolve the task** in the scheduler registry - unknown names are `422
   unknown_task`.
3. **Bind the arguments** to the task's signature (`inspect.signature(...)
   .bind`), so a missing required argument or an unknown keyword fails at
   submission time with `422 invalid_arguments` instead of inside a worker.
   A `context` parameter injected by taskflow is ignored during binding.
4. **Reject collisions** between task keyword arguments and dispatch options
   (`queue`, `priority`, `delay`, ...) with `422 reserved_kwarg`; pass those
   values positionally.
5. **Deduplicate** when `idempotency_key` is given, using the scheduler's
   persisted idempotency table (same key scope as local `enqueue`). A replay
   returns the original submission with HTTP `200` instead of `201`.
6. **Dispatch** through `Scheduler.enqueue`, honouring `queue`, `priority`,
   `delay` and the task definition's timeout/retry settings. The invocation is
   tagged `submission`, which is what the list endpoint filters on (schedule
   fires and `run-now` dispatches do not appear there).

## Authentication

Authentication is opt-in and controlled by one environment variable:

| Variable | Meaning |
|---|---|
| `TASKFLOW_WEBADMIN_API_TOKEN` | Shared API token. Unset = open access (localhost default); set = required on every `/api/submissions` route, and for every other change (see [web-console.md](web-console.md#api-token)). |

Send the token as either header:

```
Authorization: Bearer <token>
X-API-Key: <token>
```

Tokens are compared with `hmac.compare_digest` (constant time). Failures use
the console's standard error envelope:

| Status | Code | When |
|---|---|---|
| 401 | `authentication_required` | No credentials, and a token is configured |
| 401 | `invalid_auth_scheme` | `Authorization` is not Bearer (and no `X-API-Key`) |
| 403 | `invalid_token` | Credentials were supplied but do not match |

> The console has one shared token and no per-user identity: use it on a
> trusted network or behind your own auth proxy/TLS terminator. Rotate the
> token by restarting the service with a new value.

## HTTP API

All routes live under `/api` on the webadmin service. Interactive docs:
`/api/docs`.

### `POST /api/submissions`

```json
{
  "task_name": "reports.nightly",
  "args": ["2026-12-21"],
  "kwargs": {"format": "pdf"},
  "queue": "reports",
  "priority": 5,
  "delay": 0,
  "idempotency_key": "nightly-2026-12-21"
}
```

Only `task_name` is required; `args`, `kwargs`, `queue`, `priority`, `delay`
and `idempotency_key` are optional. `delay` is seconds (`0` to `250000000000`) before the
invocation becomes ready; `priority` is a 32-bit integer (higher first, per the
queue backend).

Response `201` (or `200` on an idempotent replay):

```json
{
  "id": "inv_...",
  "invocation_id": "inv_...",
  "task_name": "reports.nightly",
  "status": "queued",
  "queue": "reports",
  "priority": 5,
  "submitted_at": "2026-12-21T17:15:00Z",
  "scheduled_at": null,
  "started_at": null,
  "finished_at": null,
  "attempts": 0,
  "result": null,
  "error": null,
  "arguments_error": null
}
```

### `GET /api/submissions/{id}`

Returns the same object enriched as the invocation progresses. `status` is
taskflow's invocation state (`pending`, `scheduled`, `queued`, `claimed`,
`running`, `retrying`, `succeeded`, `failed`, `cancelled`, `timed_out`).
`result` is the decoded return value for successful runs; for failures
`result` is `null` and `error` carries the exception message. `started_at` /
`finished_at` are filled in by the worker.

A return value that JSON cannot represent, such as bytes that are not valid
UTF-8, is returned whole in the tagged form taskflow stores it in: `b"\xff\x00"`
becomes `{"__tf": "bytes", "v": "/wA="}` (base64). If a custom result
serializer leaves no such form, `result` is `null` and `error` is
`result cannot be represented as JSON`, while `status` stays `succeeded`.

### `DELETE /api/submissions/{id}`

Cancels a submission that has not started (`pending`/`scheduled`/`queued`/
`retrying`). Returns the updated object with `status: "cancelled"`. A submission
running in the service's own process is asked to stop, and the returned status
may still be `running`: poll it to see how it ends. One that runs in another
worker process cannot be stopped from here. It and finished submissions return
`409 not_cancellable`.

### `GET /api/submissions?status=&task=&limit=&offset=`

Recent submissions, newest first, tagged as submissions. `status` is an
invocation state, `task` is a task name, `limit` is `1..500` (default `50`),
`offset` skips that many (default `0`).
Invalid filters are `422`.

### Errors

Every error uses the console envelope:

```json
{"error": {"code": "unknown_task", "message": "task 'nope' is not registered", "hint": "GET /api/tasks lists registered task names"}}
```

| Status | Codes |
|---|---|
| 400 | `host_not_allowed` (see [Host names](web-console.md#host-names)) |
| 401 | `authentication_required`, `invalid_auth_scheme` |
| 403 | `invalid_token` |
| 404 | `submission_not_found` |
| 409 | `not_cancellable` |
| 413 | `payload_too_large` (request body far above `payload_max_bytes`) |
| 422 | `validation_error`, `unknown_task`, `invalid_arguments`, `reserved_kwarg`, `invalid_status`, `invalid_submission`, `payload_too_large` |

## Python client

`taskflow.remote` uses only the standard library and mirrors the endpoints. It
does not send the token on when the service redirects it to another server:

```python
from taskflow.remote import RemoteClient, RemoteError

client = RemoteClient("http://127.0.0.1:8000", token="...")

submission = client.submit(
    "reports.nightly",
    "2026-12-21",
    kwargs={"format": "pdf"},
    queue="reports",
    priority=5,
    idempotency_key="nightly-2026-12-21",
)
info = client.status(submission.id)
for item in client.list(status="failed", task="reports.nightly", limit=10):
    print(item.id, item.error)
client.cancel(submission.id)
```

`submit`, `status`, `list` and `cancel` return a typed `Submission`
(frozen dataclass). `RemoteError` exposes `status_code`, `code` and `hint`;
connection failures use `code="connection_error"`. The transport is injectable
(`RemoteClient(..., transport=...)`) for tests or a custom HTTP stack.

## CLI

```bash
# submit (repeatable --arg; each is parsed as JSON when valid, else a string)
taskflow remote submit reports.nightly \
  --url http://127.0.0.1:8000 --token "$TASKFLOW_WEBADMIN_API_TOKEN" \
  --arg 2026-12-21 --kwargs-json '{"format": "pdf"}' \
  --queue reports --priority 5 --idempotency-key nightly-2026-12-21

# inspect, list and cancel
taskflow remote status inv_123 --url http://127.0.0.1:8000
taskflow remote list --url http://127.0.0.1:8000 --status failed --task reports.nightly --limit 20 --json
taskflow remote cancel inv_123 --url http://127.0.0.1:8000
```

`--url` and `--token` default to `TASKFLOW_REMOTE_URL` and
`TASKFLOW_REMOTE_TOKEN`. The global `--json` flag prints machine-readable
output for every remote command. `remote cancel` prints the updated submission,
whose status may still be `running` when it was only asked to stop. It exits `1`
with the service hint when the submission is no longer cancellable (finished, or
running in another process than the service). Usage errors exit `2`.

## Topologies

The submission API is a producer: it writes into whatever queue/persistence
the webadmin `Scheduler` is configured with. Workers do not need to know
submissions exist.

### Single host - SQLite (default)

```
submitter ──HTTP──► webadmin (uvicorn) ──► taskflow.sqlite3 ◄── worker(s)
                                              (queue, invocations, results)
```

One process can run the API, scheduler engine, built-in worker and SPA
(`python -m taskflow.webadmin`). Keep the SQLite file on a local disk (not
NFS). Multiple processes may share the file thanks to atomic claims, but one
process is the documented default. Submissions, schedule fires and results all
live in the same database, so `GET /api/submissions/{id}` sees worker updates
immediately.

### Multi-host - Redis or PostgreSQL

```
producer(s) ──HTTP──► webadmin replica(s) ──► Redis / PostgreSQL ◄── worker fleet
                                                        │
                                              result store (Redis / Postgres / SQLite)
```

Inject a `Scheduler` wired to the shared backends into `create_app`:

```python
from taskflow.backends.redis import RedisCoordination, RedisQueue, RedisResultStore
from taskflow.backends.postgres import PostgresPersistence
from taskflow.scheduler.scheduler import Scheduler
from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings

scheduler = Scheduler(
    queue=RedisQueue("redis://queue:6379/0"),
    persistence=PostgresPersistence("postgresql://taskflow@db/taskflow"),
    results=RedisResultStore("redis://results:6379/1"),
    coordination=RedisCoordination("redis://queue:6379/0"),
)
app = create_app(Settings(api_token="..."), scheduler=scheduler, tasks=[...])
```

Rules for multi-host:

- Every webadmin replica and worker must point at the **same** queue and
  persistence backends; a submission is only visible to workers in that
  cluster.
- Run several webadmin replicas behind a load balancer; submission state is in
  the shared persistence, not in process memory.
- The API token must be identical on every replica.
- Results must be reachable by both the workers that write them and the
  webadmin replicas that read them for `GET /api/submissions/{id}`.
- One scheduler engine with the built-in worker enabled per host is fine; the
  engine's atomic schedule claims prevent duplicate fires.

## Security notes

- Set `TASKFLOW_WEBADMIN_API_TOKEN` before binding the service beyond
  `127.0.0.1`; without it the whole API is open. With it, viewing schedules,
  runs and workflows still needs no token.
- Terminate TLS in front of the service - the token is a bearer secret.
- The token is not logged, but submitted task arguments are persisted like any
  invocation; do not submit secrets as task arguments.
- `idempotency_key` values are scoped per tenant + task name and expire after
  the task's idempotency TTL (24 hours by default).
