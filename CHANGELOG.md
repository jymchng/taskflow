# Changelog

All notable changes to taskflow are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
versions follow [Semantic Versioning](https://semver.org).

## [Unreleased]

### Added

- `SchedulerConfig.retention_days` (`TASKFLOW_RETENTION_DAYS`) permanently deletes
  tasks, with their attempts, results and checkpoints, that many days after they
  finished. Off by default. Tasks that an unresolved dead letter, an unfinished
  workflow, a one-off schedule or an idempotency key still needs are kept. Custom
  persistence backends need the new `retention` capability. See
  `docs/guides/reliability.md`.
- Web console: run, schedule and submission details show why stored task
  arguments can't be read (`arguments_error`) and what to do about it.
- Web console: `/workflows` lists workflow executions with a status filter and
  paging, and `/workflows/:id` draws the step graph with live statuses, next
  to the same steps, dependencies and errors as text. Read-only. See
  `web/docs/workflows.md`.
- CLI: `taskflow remote cancel <submission-id>` cancels a pending submission
  against a running webadmin service (wrapping `RemoteClient.cancel`), prints
  the updated submission and supports `--json`. Not-cancellable submissions
  exit `1` with the service hint. See `docs/cli.md` and
  `docs/remote-submission.md`.
- Scheduler engine introspection: per-tick timing and dispatch counters (due
  schedules, dispatched runs, skipped/late by reason) through
  `Scheduler.get_engine_stats()`, `Scheduler.health()` and the web console's
  `GET /api/scheduler`; a per-schedule preview at
  `GET /api/scheduler/next-runs`; exactly one structured log line per tick
  with duration and outcome.
- `SchedulerConfig.dispatch_batch_size` (default `100`) tunes how many due
  schedules one tick claims. `tick_interval` and it are validated eagerly and
  documented in `docs/guides/scheduling.md` and `docs/web-console.md`.
- Web console test harness: Vitest + Testing Library (jsdom) with `npm test`
  and `npm run test:watch`, first suites for the shared status mapping, the
  typed API client's error envelope and pagination, and shared UI components
  (`ErrorState`, `EmptyState`, `RunStatusBadge`); CI's web job now runs
  `npm test` before the build.
- Pluggable poison-message failure signatures: `@task(poison_signature=...)`
  and `SchedulerConfig.poison_signature_default` override how consecutive
  identical failures are detected (default: exception type + normalized
  message, unchanged). Custom signatures may return any object; values are
  coerced to strings and long ones hashed so headers stay bounded. See
  `docs/guides/advanced-reliability.md`.
- Web console: a request body far above `payload_max_bytes` gets a
  `413 payload_too_large` before it is read to the end.

### Changed

- PostgreSQL: looking up the runs of one schedule, which `overlap_policy` does on
  every fire, no longer scans the whole invocation table. The first start of
  this version builds an index for it; see `docs/backends/postgres.md`.
- Redis: recovery of crashed workers no longer reads every stored execution on
  each pass (every 5 seconds), which held up the scheduler longer with every
  finished task. It looks up unfinished invocations only. An attempt left open
  by a worker that died after its task had finished is marked `lost` some passes
  later; see `docs/backends/redis.md`.
- Web console: with `TASKFLOW_WEBADMIN_API_TOKEN` set, every request that changes
  something needs the token, not only submissions. Viewing stays open, and
  without a configured token nothing changes. **Upgrade note:** scripts that
  create, edit, delete, pause, resume or run schedules without a token now get
  `401`; send `Authorization: Bearer <token>`. In the browser, save the token
  under Settings once. See `docs/web-console.md`.
- Web console: starting without a token on an address others can reach, such as
  `0.0.0.0` in the Docker image, logs a warning.
- Redis: lists of invocations, events, dead letters and schedules are read in
  pipelines instead of one round trip per stored record. A page of 100,000
  invocations took 100,002 round trips and now takes 3 without a filter.
- The check behind `overlap_policy` asks for unfinished runs only, through the
  new `InvocationFilter.statuses`. It no longer slows down with finished tasks,
  and it sees an active run even when 50 newer ones have finished; the policy
  was ignored then. Custom backends that ignore `statuses` work as before.
- Starting a workflow takes one write transaction less: its first save already
  contains the first steps' reservations. If the process dies right after that
  save, recovery enqueues the steps once the 60-second reservation has expired.
- `taskflow doctor` also probes the `web` (`fastapi`, `uvicorn`) and
  `tracing` (`opentelemetry`) extras and prints the matching
  `taskflow[web]` / `taskflow[tracing]` install hints. Missing optional
  integrations remain non-fatal.
- CLI: a config file whose `backend` is not `memory` or `sqlite` is rejected
  with exit code `1`, including by `config validate` and `doctor`. It silently
  ran on in-memory backends before, so `backend health` reported healthy.
- `worker start` without `--queues` consumes the configured worker queues, else
  `default_queue`, instead of always `default`.

### Fixed

- PostgreSQL: a coordination lock or `token_bucket` rate limit that several processes
  use for the first time at the same moment works. All of them got the lock, so with
  `scheduler_leader_lock` several schedulers led until the next tick, and each could
  take the full capacity of the bucket.
- Redis: queue counts (`taskflow queue inspect`, `queue_depth` in the console) are
  read as one snapshot. A message on its way back from an expired lease could be in
  none of them, so a queue that held work looked empty, for example to an autoscaler.
- Cancelling a running task reports what happened. `cancel()`, `taskflow task
  cancel` and `DELETE /api/submissions/{id}` reported success for a task that
  runs in another process or was just finishing, although nothing stopped it.
  They now report that it was not cancelled, and why. `cancel()` also reaches a
  running task on its sixth or later attempt.
- Composite triggers: a long exclusion, such as twelve days of a schedule that
  runs every minute, no longer ends the schedule for good. If the next run really
  cannot be found, the schedule is paused with an error in the log.
- A cron or calendar member of a composite trigger keeps its timezone when it is
  given as a `ZoneInfo`. It ran in UTC, so **its fire times change** once the
  schedule is stored again. A `tzinfo` without a name now raises `ValueError`.
- Calendar rules with explicit dates more than five years ahead run; before,
  the schedule stayed active without a next run.
- The last run of a cron expression with a year field is no longer lost, nor is
  any due run whose trigger fails to compute the run after it.
- Event-triggered schedules (`@schedule(on_event=...)`) stop at `max_runs` and keep
  `run_count` and `last_run_at` right, also with simultaneous events and several
  schedulers. They ran on every event, and SQLite and PostgreSQL logged "failed to
  fire" for runs that were dispatched. They also respect `start_at`, `end_at` and
  `overlap_policy`, and are found among more than 500 active schedules.
  `overlap_policy="queue"` with `on_event` now raises `ConfigurationError`.
- PostgreSQL: two processes that take the same new coordination lock at once can
  no longer both get it.
- Resuming a schedule no longer skips its next run: each pause and resume of a
  daily 09:00 schedule moved it one more day ahead. The same happened on
  `reschedule()`, where a new trigger also started only after the next run of the
  old one. Resuming no longer overwrites a concurrent change or repeats a run,
  drops a due run of a schedule that is already active, or runs a schedule once
  more after its `end_at`.
- Cancelling a task that a worker has claimed but not started, for example while it
  waits for a concurrency slot, cancels it from any process. It was reported as
  cancelled and ran all the same.
- A `sliding_window` rate limit lets waiting tasks run once the window has room.
  Their own polls counted as events, so at a short window none ever ran and each
  failed with `RateLimitExceededError` after `rate_wait_timeout`. On PostgreSQL,
  concurrent tasks can no longer exceed the limit. Custom coordination backends
  should honour `limit_hint` in `record_and_count`.
- `taskflow worker start` and `scheduler start` end after draining although a
  synchronous task still runs. The process waited for that task, for up to its
  whole length, while another worker could already run it again. It now ends with
  exit code `3` once the tasks are requeued and the stores closed. See
  `docs/cli.md`; systemd units should set `SuccessExitStatus=3`.
- `Scheduler.stop(grace=...)` returns although an async task suppresses
  cancellation. It waited for that task without a limit, so the backends were
  never closed. It now waits up to 5 seconds after cancelling, as the worker does.
- `Worker.stop()` returns only once the worker has stopped claiming. A poll in
  progress could still claim a message after it. A result that is being saved
  when `drain_grace` ends gets up to 5 more seconds; the save was interrupted,
  which left the task `succeeded` without a result.
- SQLite: blocking synchronous tasks no longer hold up the store. They shared a
  small thread pool (8 threads on 4 CPUs) with it, so when they filled it, leases
  were not renewed and a stopping worker could not hand its tasks back.
- Docs: `docs/guides/scheduling.md` shows how to find the one-shot runs that 0.3.0
  dropped when no scheduler was running at their `run_at`. The upgrade note
  covered only those whose schedule is still `active`.
- CLI: a command refuses or works, instead of doing half or ignoring an option.
  `workflow retry` takes `--app` and, like `Scheduler.retry_workflow`, leaves the
  workflow unchanged when a step it would enqueue has no registered task; it used
  to stay `running` with nothing queued. `events replay` takes `--app` too, as it
  could not reach any handler. `--json` before the subcommand works for every
  command that prints data, `doctor` accepts `--config` after it, and `web serve`
  honours `TASKFLOW_WEBADMIN_HOST` and `TASKFLOW_WEBADMIN_PORT`, which `--host` and
  `--port` override.
- Redis: a timeout or missing permission while connecting is reported as such, not
  as "Lua scripting is not available".
- Editing a schedule no longer overwrites a concurrent change, repeats a run or
  drops one that is due, and an edit that is refused changes nothing. A paused
  schedule can no longer fire while it is edited in the web console.
  `taskflow schedule recalc` waits for a `start_at` that is still ahead.
- Cancelling a task while its worker submits a retry, or a `schedule_once` run
  just as it fires, can no longer be undone; the task could run after it was
  reported as cancelled.
- A task that fails finally always gets exactly one dead letter. It had none when
  the worker died just after writing the failure, and a redelivered message of a
  task no worker knows added a second one. Custom persistence backends should
  implement the `transition_effects` capability; see
  `docs/development/custom_backend.md`.
- `scripts/install.sh --system` passes its options on when it re-runs itself
  through `sudo`. It dropped them all, so `--prefix`, `--version` and
  `--from-source` had no effect and `--system --dry-run` started a real install.
- `taskflow web serve` starts the web console. It always exited with
  `asyncio.run() cannot be called from a running event loop`.
- `scheduler.diagnostics()`, `taskflow diagnose` and
  `scheduler.autoscaling_snapshot()` report how many messages each queue holds
  (ready, delayed and in flight). The number was always `None`.
- Web console: keyboard focus goes to the new page's heading after a
  navigation instead of the page body, and stays in place after a cancel (see
  `web/docs/focus.md`). Browser Back and Forward ask before they discard
  unsaved edits. A submission cancelled before it started reads "Never
  started", not "Not finished".
- Security: `scheduler.health()` with the Redis backend returned the connection
  URL including its password, and so did every readiness endpoint built on it.
  The "cannot reach" errors of the Redis and PostgreSQL backends contained the
  password as well. It is now shown as `***`. Change passwords that such an
  endpoint or your logs may have exposed.
- Security: `redact_mapping`, and with it `AdminAPI.inspect_task`, only hid a
  sensitive value when it was a string. A dict, list or number under a key such as
  `password`, and a dict under a key declared in `sensitive_args`, stayed readable.
  They now show as `***`, which also applies to numbers such as `max_tokens`.
- Security: arguments passed by position were shown in full even if declared in
  `sensitive_args`: by `AdminAPI.inspect_task`, and with the keyword arguments by
  `AdminAPI.list_tasks`, `list_schedules` and `list_dead_letters`,
  `Scheduler.export_dead_letters` and `taskflow dead-letter inspect` and `export`.
  All of them now show sensitive arguments as `***`. If the task is not
  registered in the process, which arguments are sensitive is unknown, and all
  are hidden. The two commands accept `--app` for that. `Scheduler.list_tasks`,
  `get_task` and `list_dead_letters` still return the stored values.
- Security: `taskflow workflow inspect` printed the stored workflow with all its
  arguments. It now hides workflow inputs, mapped items and event payloads, and
  the arguments of steps and compensations like `taskflow dead-letter inspect`.
  `Scheduler.get_workflow` still returns the stored values.
- Web console: when the API refuses to create or edit a schedule or to submit a
  task, the error scrolls into view and gets keyboard focus. It appeared above
  the form, often off screen. Its "Open Settings" link is readable in the light
  theme.
- Web console, found in a real browser: long task names and database paths no
  longer widen pages at 375 px or cover the next field; Settings reports an API
  token as accepted only when a protected endpoint accepts it, and the
  access-token banner stays until then; just-finished runs no longer read "in 4
  seconds"; the command palette scrolls to the selected option; keyboard focus
  survives opening and closing the schedule editor; error details meet contrast
  requirements.
- `max_concurrency`, `queue_limits` and `global_concurrency` hold for tasks that
  run longer than 5 minutes. On SQLite, Redis and PostgreSQL such a task lost its
  slots after that time, so more tasks ran than allowed. Workers now renew them
  with each heartbeat. Many tasks waiting for such a slot also no longer keep
  each other from getting a free one. Custom coordination backends should add
  `lease_set_renew` and `lease_set_try_add`; without them they behave as before.
- Queue, global and task concurrency slots are given back however an attempt
  ends. An attempt that failed waiting for its rate limit, or was stopped by
  shutdown while waiting, kept the slots it already had. Enough of these stopped
  the queue until a restart (up to 5 minutes per slot on SQLite, Redis and
  PostgreSQL), and its tasks stayed `claimed`.
- PostgreSQL: starting an instance no longer deadlocks with instances that are at
  work, which failed the start or one of their operations with `deadlock
  detected`. On an up-to-date database it takes no table locks at all, so it does
  not wait for a running backup either.
- Security: task arguments that came from outside as JSON could contain a
  taskflow type tag (`{"__tf": ...}`). The SQLite, Redis and PostgreSQL backends
  decoded it when they loaded the task and called whatever importable object it
  named, whatever `serialization_allowed_imports` said. Such a dict is now stored
  and returned as data, and a tag can only build an enum, dataclass or pydantic
  model. Versions before this one cannot read a stored dict with a `__tf` key.
- `JSONSerializer.deserialize` raises `DeserializationError` for JSON nested deeper
  than Python can parse, no longer `RecursionError`.
- `schedule_once` and `enqueue_at` store the run and its schedule in one atomic
  write on the memory, SQLite, Redis and PostgreSQL backends. A process that died
  between the two writes left a run that stayed `scheduled` forever. Custom
  backends work as before and can add `save_scheduled_invocation` for this.
- `bulk_retry_dead_letters` no longer stops with `ConfigurationError` at a run
  that was already retried. It skips resolved dead letters, retries a run with
  several open ones once, goes on after an entry that cannot be retried, and
  lists those in `failed` on the returned list.
- A manual retry whose enqueue fails puts the run back to `failed` or
  `timed_out`. It stayed `queued` without a message before and never ran.
- One-shot runs (`schedule_once`, `enqueue_at`, `once` schedules in the web
  console) are no longer lost when `run_at` has passed or passes while they are
  saved: they run at once, subject to the misfire policy. Pausing and resuming,
  or rescheduling, a pending one-shot no longer loses it either. Runs already
  stuck stay as they are; see "One-shot runs stuck since an earlier version" in
  `docs/guides/scheduling.md`.
- Several schedulers on one SQLite or PostgreSQL store no longer relay each
  enqueued message once per scheduler, and a duplicate message can no longer
  take a claimed task from a live worker. Together these could run a task twice
  or leave it waiting for its lease. Custom persistence backends should
  implement `claim_invocation`; see `docs/development/custom_backend.md`.
- A retry is no longer lost when the worker dies between recording the failure
  and requeueing the task, or when another worker receives the retry message in
  that moment. The task stayed `RETRYING`, or `QUEUED` without a message,
  forever. A message that finds its task `RETRYING` or `RUNNING` without any
  running attempt now restarts it, which also frees tasks stranded earlier if
  their message still exists. See `docs/architecture/guarantees.md`.
- Redis: recovery of a task whose worker died now marks the attempt lost and
  requeues the task in one atomic step. A recovery interrupted between the two
  left the task `RUNNING` forever.
- A worker that claims one of its own messages again after losing the lease
  keeps renewing the new attempt when the old one ends. The new attempt could
  lose its lease while running, and the task then ran again.
- `handle.result()` no longer loses the error type and traceback of a task that
  failed a moment earlier: it waits up to one second for the stored error. A
  timed-out task without a stored error raises `TaskTimeoutError`.
- Notifications: the Discord, Telegram and email channels no longer block the
  event loop while they talk to the service, which froze heartbeats and every
  running async task, and made `attempt_timeout` ineffective. Blocking calls now
  run in a few threads owned by each channel. See `docs/notifications.md`.
- Two `@event_handler(..., dedup=True)` handlers without a `name` on the same
  event type shared one identity, so the second never ran. Registering the
  second now raises `ConfigurationError` asking for a `name`. Existing
  identities are unchanged. **Upgrade note:** an application with such a pair
  fails at registration until one of them is named.
- Emitting a lifecycle event outside a running event loop no longer raises a
  "coroutine was never awaited" warning. An async listener is still skipped in
  that case, with a log warning, because there is no loop to run it on.
- Process tasks: one child process dying no longer makes every later process
  task fail until the worker restarts, nor fails the other tasks running at that
  moment. Only the attempt in that child fails, by the normal retry rules, and
  the next one gets a new child. See `docs/guides/tasks.md`.
- Web console: an open dialog no longer moves keyboard focus when the page
  behind it re-renders, for example on each poll of a running submission.
- An unknown key in `[taskflow.worker]` (`WorkerConfig.from_dict`) is a
  `ConfigurationError`, as in `[taskflow]`; it was ignored. The CLI warns on
  stderr when `TASKFLOW_BACKEND` or `TASKFLOW_SQLITE_PATH` is set, because it
  reads both from the config file only.
- The built-in worker with `worker_adaptive_concurrency` can grow to
  `worker_max_concurrency`; the default executor capped it at
  `worker_concurrency`. An executor passed to `Scheduler` keeps its own limit.
- CLI: `worker start` applies `[taskflow.worker]`, and every command that
  builds a scheduler applies `TASKFLOW_*` environment variables; both were
  ignored. Precedence is flag, environment, file, default. Concurrency above
  `worker_concurrency` (default `10`) is no longer capped by the task executor.
  See `docs/cli.md`.
- `payload_max_bytes` applies to every path that creates work. It was only
  checked on schedule fires, where a refused fire was retried forever with
  nothing but a log line; it is now recorded as a `FAILED` run. Refusals raise
  the new `PayloadTooLargeError` (a `SerializationError`; 422
  `payload_too_large` in the web console API). Lowering the limit no longer
  blocks a pending `schedule_once` run. See `docs/guides/tasks.md`.
- `SchedulerConfig.from_env()` parses dict fields such as
  `TASKFLOW_QUEUE_LIMITS` as JSON and rejects unrecognized booleans, which
  were read as `false`. `WorkerConfig.from_env()` is new.
- CLI with `backend = "sqlite"`: worker retries, `task retry`,
  `dead-letter retry` and schedule fires are dispatched to the configured
  database. They went to a discarded in-memory queue, which left invocations
  `queued` forever. `queue_limits`, `global_concurrency` and
  `rate_wait_timeout` from the config file now also apply there.
- Redis: a client dying at any point while requeueing a message or relaying the
  outbox no longer loses it. Outbox records are now always leased (30 seconds by
  default), so records left by a failed relay, also by earlier versions, are
  relayed again.
- A worker that lost its lease can no longer requeue, acknowledge or extend the
  lease of a message another worker is already running. `QueueBackend.reject()` and
  `acknowledge()` take an optional `claim=` (what `dequeue()` returned), and all
  built-in queues refuse a claim that is no longer current with
  `MessageNotFoundError`, also in `renew_lease()`. Third-party queues keep working
  unchanged; they get the claim once they declare the new `fenced_claims`
  capability. On
  PostgreSQL, `reject()` of a message that is not in flight now raises
  `MessageNotFoundError`, as on the other backends, instead of doing nothing.
- Redis persistence: paused, disabled, completed or leased schedules no longer
  starve due ones. The due set now holds active schedules only and each claim
  call examines a bounded number of entries; sets filled by earlier versions
  drain by themselves.
- A worker that lost its lease can no longer overwrite the outcome, ack the
  message or requeue the task of the worker that took over. Worker transitions
  are checked against the running execution and its fence through the new
  `transition_invocation(owner=...)` and `fenced_transitions` capability.
  Custom persistence backends without it keep the old behaviour and log a
  warning. An attempt that dies while recording its final failure is now
  recovered. See `docs/architecture/guarantees.md` for rolling upgrades.
- Tasks that run longer than `lease_seconds` (default 300 s) are no longer
  marked lost and re-executed while healthy. Heartbeats now renew the lease on
  the execution record as well as the message, through the new
  `PersistenceBackend.renew_execution_lease()`, which custom backends should
  implement. See `docs/architecture/guarantees.md`.
- Tasks running when their worker crashed, or that outlived `drain_grace`, are
  no longer lost. A redelivered message whose invocation is still `RUNNING` is
  deferred instead of acked (new `deferred` worker counter), and a draining
  worker cancels the attempt and returns the invocation to `QUEUED` before
  requeueing its message. See `docs/architecture/guarantees.md`.
- PostgreSQL backend parity found by running the contract suites against a
  live server: rows are now mapped to dictionaries consistently, delayed
  messages become claimable when due, the transactional outbox insert matches
  its placeholders, and `PostgresCoordination` gained `connect()`/`now()`.
- Web console: jumping to another page with the command palette (Ctrl/Cmd+K)
  now asks before discarding unsaved schedule changes, as links do, and a
  failed background refresh no longer replaces the schedule page and drops an
  open edit.
- Web console: the runs search box accepts spaces, and "Last run" on the
  schedules list updates after "Run now" and follows an active run until it
  finishes.
- Deployment assets: `deploy/docker-compose.yml` builds and starts again, and
  its scheduler and workers share one SQLite database, so scheduled tasks are
  executed. `deploy/k8s/taskflow.yaml` runs the scheduler and worker in one pod
  on a persistent volume instead of a separate in-memory store per pod. Redis
  gets a valid `noeviction` policy.
- `@schedule()` declarations no longer add another copy of their schedule to a
  persistent store on every scheduler start, where all copies fired. Each
  declaration has one schedule, also when several schedulers start together; a
  changed declaration updates it, and pauses, run counts and console edits
  survive restarts. New `@schedule(key=...)` names a declaration. Copies left
  by earlier versions are reported, never deleted: see "Copies left by earlier
  versions" in `docs/guides/scheduling.md` before upgrading. PostgreSQL
  processes starting together no longer deadlock while creating the tables.
- Changing a `@schedule()` declaration while another scheduler fires that schedule
  no longer blocks it for up to a minute and then repeats the run. A one-shot
  that came due while no scheduler ran is no longer lost when its declaration's
  timing changes in the same restart.
- `schedule_interval()` accepts `jitter=` and `align_to=`, as the scheduling
  guide showed and `@schedule()` already did. Every Python example in that guide
  now runs as written and is executed by a test.
- Redis backend parity: `save_schedule` bumps the revision like the other
  backends, outbox records expose `attempts`/`last_error`, and
  `mark_outbox_sent` also clears recovered (pending) outbox entries.
- Web console: editing the interval of a fixed-delay schedule
  (`fixed_rate: false`) keeps it fixed-delay instead of silently switching it
  to fixed rate.
- Scheduler: the first fire of a schedule is no longer lost when the engine
  reaches it late (after a restart or a slow tick). It now follows the
  schedule's misfire policy for one-shot, cron, calendar and interval
  schedules. A one-shot dropped by `skip` has its invocation cancelled, and a
  one-shot whose invocation was already started or cancelled is not
  dispatched again.
- Web console API: a task result that JSON cannot represent (non-UTF-8 bytes,
  for example) no longer makes `GET /api/submissions` and
  `GET /api/submissions/{id}` return 500. The result is returned in its stored
  tagged form; see `docs/remote-submission.md`.
- SQLite and PostgreSQL sliding-window rate limits are isolated per key: a short
  window on one task no longer erases the history of others, and cleanup keeps
  events that are still inside a window longer than an hour. SQLite databases
  migrate to schema version 3 on connect (additive).
- Memory backend parity: `list_workflows` returns workflow documents (dicts),
  newest first, instead of `WorkflowRecord` objects, which made
  `GET /api/workflows` return 500. The protocol documents the item type and
  the contract suite checks it on every backend.
- Workflows: a `map_over` step over an empty collection succeeds instead of
  never finishing, ordered map results and `wait_for_event` payloads are
  passed to dependent steps as documented, and a `wait_for_event` entry step
  suspends the workflow instead of being run immediately. A step without
  declared `args` that follows a map or wait step now receives that result as
  its first argument.
- Reusing an idempotency key after it expired, but before cleanup removed it, no
  longer raises `IntegrityError` on SQLite or silently stops deduplicating on
  PostgreSQL. On Redis the key and its invocation record are now written
  together, so concurrent callers cannot both be treated as the first one.
- Redis result store: `handle.result()` works again. Results were read back with
  JSON quotes around their format and type, so every result failed with
  `ConfigurationError`. Results stored by earlier versions become readable,
  `expires_at` is kept, and overwriting a result also replaces its TTL.
- Workflows: concurrent step completions no longer enqueue downstream steps,
  map members or compensations more than once. Documents are saved by
  compare-and-set on a new `revision`, and a step's invocation id is saved
  before it is enqueued. A crash in between is recovered, also when no further
  completion event arrives. Documents without a revision keep working; upgrade
  all schedulers and workers together. `run_workflow` cancels the workflow when
  it raises, and cancelling marks unfinished steps `cancelled`.
- `PersistenceBackend.save_workflow_state` takes `expected_revision` and returns
  whether it saved. Third-party backends must implement both.
- Workflow wait steps: `wait_timeout` is enforced; a step with both a task and
  `wait_for_event` runs its task after the event, with the payload as argument;
  an event for another wait step is no longer lost while the workflow is
  suspended. This also applies to workflows that are already suspended.
- A workflow step that is being enqueued while the workflow is cancelled or
  fails is now cancelled too, instead of running in a finished workflow.
- Redis: a workflow is listed only under its current status. Entries that earlier
  versions left under an old status are skipped and removed when listing.
- `list_workflows` returns the newest workflow first in a stable order on every
  backend. PostgreSQL returned the oldest first and Redis had no order, so pages
  could repeat or miss workflows. On Redis, workflows started by an earlier
  version have no creation time and are listed last.
- Web console API: creating or updating a schedule with an invalid `queue` name
  returns 422 instead of storing it.
  Submissions report it as `validation_error` (was `invalid_submission`) and no
  longer accept an empty `queue`.
- Web console API: out-of-range `offset`, `priority`, `delay`, `max_runs`,
  interval `seconds` and `run_at` values, and timezone names such as
  `Europe`, return 422 instead of 500. The bounds are in the OpenAPI document
  and `docs/web-console.md`; `priority` and `max_runs` are limited to 32 bits,
  which PostgreSQL requires.
- Cron and daylight saving time: when clocks go back, periodic expressions such
  as `*/15 * * * *` run through both passes of the repeated hour instead of
  pausing for it, and a schedule first evaluated inside that hour no longer
  fires on every tick. Fixed local times such as `30 1 * * *` still fire once.
  When clocks go forward, no skipped local time is dropped any more.
- Jittered intervals no longer lose runs. A run's lateness is measured from its
  shifted time, not from its slot, so `misfire_policy="skip"` no longer drops
  runs shifted by more than `misfire_grace_seconds`, and `fire_once` no longer
  reports them as late. Composite triggers with a jittered member drew a new
  shift when the run was due and dropped it if that one was later.
- Six-field cron expressions (croniter) are evaluated in the schedule's
  timezone. They were evaluated in UTC, so **their fire times change** for
  schedules in any other timezone.
- Calendar rules no longer lose a fire when clocks go forward: with daily times
  02:15 and 03:00, the skipped 02:15 ran at 03:15 and 03:00 never ran.
- A schedule no longer runs once after its `end_at`. This happened when the
  first run was already past the end, or when `reschedule(end_at=...)` moved the
  end before the next run. The schedule now completes without that run.
- `misfire_policy="fire_all"` now runs the whole backlog when the latest missed
  fire is within the grace window; it used to run only that one. Fires beyond
  `misfire_catchup_limit` are counted as skipped, catch-up stops at `end_at`, and
  no policy dispatches more than `max_runs`.
- Redis persistence: tasks receive their arguments with the types they were sent
  with. Datetimes, tuples, bytes, sets, `Decimal`, `UUID`, `SecretRef` and the
  other supported types arrived as strings or lists on direct runs, retries and
  scheduled runs. Records of earlier versions still load, and instances of both
  versions can share a database; see `docs/backends/redis.md`.
- One record whose arguments cannot be read, for example because a class was
  renamed, no longer breaks task and schedule lists, the web console API and the
  CLI. Such records are returned with `arguments_error` set. A worker that cannot
  read the arguments fails the task instead of never finishing it, and a retry
  works once the class can be imported again. See `docs/guides/tasks.md`.
- PostgreSQL: checkpoints that are not a JSON object load again (a list or string
  raised `CheckpointError`; `None`, `0`, `False` and empty values came back as
  `{}`), and event payloads that are lists are returned as valid JSON. NaN,
  infinity and `"\u0000"` can be saved, as on the other backends. The checkpoint
  and event JSON columns become `TEXT` on the first connect; see
  `docs/backends/postgres.md` before upgrading a large event log.
- PostgreSQL: instances that start at the same moment no longer fail with
  `deadlock detected` while they create the tables.
- Composite `and` triggers end when a member has no more fires. They raised
  `AttributeError`, so the last fire was never dispatched and the engine retried
  the schedule forever. Exclusions of a nested composite are now respected.
- `emit_event` reaches every suspended workflow. It looked at 500 at most, so
  with more of them some never got their event. Workflow recovery no longer
  starves old workflows while new ones keep arriving. New persistence method
  `iter_workflows()`, which custom backends should implement; SQLite databases
  migrate to schema version 4 on connect (one new index).
- Workflow inputs, step arguments, map items and event payloads keep their types
  on SQLite, Redis and PostgreSQL. Datetimes, bytes, `Decimal` and `UUID` arrived
  as strings, tuples as lists. Workflows stored by earlier versions still load,
  and older instances can work on the same workflows.
- `scripts/install.sh` installs this project. Without options, and with
  `--version`, it asked PyPI for `taskflow`, which is OpenStack's unrelated
  library, and failed. It now installs the checkout it is in, or the release tag
  on GitHub for `--version`; copied out of a checkout, it needs one of
  `--version` and `--from-source`. The documentation no longer says to
  `pip install taskflow`.
- `scripts/install.sh --system` gives an install that every user can run. It put
  the managed Python in root's home directory, or used one in the caller's, and
  followed a private umask. It also no longer writes to the caller's home
  directory as root.
- `scripts/install.sh` checks the prefix before it downloads anything, downloads
  nothing with `--dry-run`, and with `--no-uv` no longer leaves a broken
  virtualenv that made every later run fail.
- Documentation: the examples were run against the code and the wrong ones
  corrected. The quickstarts in the README and `docs/getting_started.md` failed
  because they never registered their task. The distributed example now leaves
  execution to its worker process, as it says, and the custom queue example no
  longer fails each time it is idle.

### Performance

- A stored workflow value whose class now refuses it (a stricter dataclass, or a
  module that fails to import) no longer stops events, recovery and listings for
  all other workflows. It stays plain, like a value whose class is missing.
- Redis queue: claims read a per-queue priority index instead of scanning the
  whole keyspace, so their cost no longer grows with stored records (idle claim
  with 100,000 other keys: 163 ms -> 0.2 ms). Messages pushed by older versions
  during a rolling upgrade are still found.
- The #13 scheduler tick benchmark is reused as a regression test with a
  documented 250 ms CPU-median ceiling (see `docs/benchmarks.md`).
- Web console: content-hashed `/assets/*` files are cached immutably
  (`Cache-Control: public, max-age=31536000, immutable`), the SPA shell is
  `no-cache` so deploys are picked up immediately, and responses of 1 KiB or
  more are gzipped when the client supports it.
- The scheduler engine keeps a due-schedule min-heap index (SCH-011): an idle
  tick skips the due-scan claim entirely while the earliest known fire is in
  the future (0.43 ms -> 0.004 ms CPU per idle tick with 1,000 schedules),
  while the atomic polling claim remains the correctness layer. The index is
  rebuilt when it drifts from the store and reconciled periodically through
  `SchedulerConfig.due_index_refresh_interval` (default `5.0` s) so schedules
  changed by other processes are still picked up.

## [0.3.0] - 2026-12-21

Ergonomics and performance release. Strictly additive over 0.2.0: the full
0.2.0 suite passes unchanged, plus the new tests.

### Added

**Ergonomics**
- `taskflow.managed` (async lifecycle scope for a `Scheduler`), `run_task`,
  `gather`, `as_completed` and `wait_all` helpers in `taskflow.shortcuts`,
  exported from the package root.
- `TaskHandle` is now awaitable and gains `done()` and `map()`.
- `TaskContext` helpers: `log_fields()`, `log(level, msg, **fields)`,
  `debug`/`info`/`warning`/`error`, `has_deadline`, `deadline_exceeded`,
  `elapsed()` and `is_retry`.
- CLI: `taskflow version` (plus `--version`), `taskflow doctor` with
  dependency probes and hints, `taskflow config validate`, `--json` output,
  documented exit codes and friendlier stderr errors
  (`TASKFLOW_DEBUG=1` restores tracebacks). See `docs/cli.md`.
- `TaskflowError` gains optional structured `hint`/`context`, `with_hint()`,
  `with_context()` and `to_dict()`; `ValidationIssue`, `ValidationErrors`
  and `ValidationCollector` aggregate configuration problems instead of
  stopping at the first one. See `docs/errors.md`.
- Python 3.14 and 3.15 are now classified, tested in CI and supported
  alongside 3.12 and 3.13.

### Performance

- Memory queue: uncontended enqueue skips the state lock, claiming skips
  empty queues, notifications are only issued when a consumer waits, and the
  delayed/ready heaps avoid redundant work. Direct enqueue microbenchmark
  0.96 us -> 0.24 us per message (~4x); the end-to-end enqueue benchmark
  improved ~20% in paired A-B.
- **JSON serializer:** cached encoder, compact separators and decode fast
  paths; encode 245k payloads/s, decode 275k payloads/s in the new
  microbenchmarks.
- **Scheduler engine:** per-tick trigger construction is cached (bounded LRU
  keyed by frozen spec + default timezone), misfire policies are interned,
  fire time is normalized once, and outbox-dispatch selection is cached.
  Paired A/B on 1,000 schedules: 6.35 ms -> 5.45 ms CPU per tick (~1.20x).
- **Worker:** transition guard sets reused, task logger hoisted, one
  timestamp per finalize, middleware dispatch skipped when empty, and
  `wants_context()` memoized with an identity-checked bounded cache. CPU per
  task fell ~9-11% in the paired benchmark; the official throughput benchmark
  is poll-interval saturated and showed no significant wall-clock change.

### Fixed

- CI uses a uv-managed environment instead of `uv pip install --system`
  (which fails on externally managed runners), and the Python matrix covers
  3.12-3.15.
- The delayed-requeue regression test uses a delay large enough not to be
  overtaken by event-loop timer overshoot on a loaded machine.

## [0.2.0] - 2026-12-01

Advanced Features and Platform Enhancement release (PRD phases 1–8 of the
enhancement document; Phase 0 reconnaissance report in
`docs/phase0-report.md`, acceptance matrix in `docs/acceptance.md`).
Strictly additive over 0.1.0; the full 0.1.0 suite passes unchanged.

### Added

**Scheduling reliability (PRD 4)**
- Injectable `Clock` protocol (`taskflow.clock`) with `SystemClock` and
  `FakeClock`; the engine honors an injected clock when provided (SCH-010).
- `IntervalTrigger` gains `jitter` (bounded random dispatch offset) and
  `align_to` (wall-clock aligned grids) (SCH fixed-rate/delay extensions).
- `CompositeTrigger` with documented AND/OR semantics and optional exclusion
  list; jittered members are rejected in AND combinations.
- `EventTrigger`: schedules fired by application events; never time-claimed.
- Schedule **revision numbers** on every mutation; the engine validates the
  revision it claimed before releasing; stale advancements are discarded
  (SCH-005). SQLite schema migrates additively (v1 → v2).
- Schedule **overlap policies**: `allow` (default), `forbid` (skip while
  busy), `queue` (defer the due fire), `coalesce` (merge into the active
  execution), `replace` (cancel the active run, then dispatch) (SCH-008).
- Schedule lifecycle: `disable_schedule`, `enable_schedule`,
  `clone_schedule`, `expire_schedule`, `recalculate_schedule` (PRD 4.7).
- `preview_schedule` / `preview_trigger`: upcoming fire times without
  dispatching (SCH-009).
- Outbox dispatcher leases: batch claiming with `claimed_by`/lease expiry,
  failure recording with attempt counts, expired-claim recovery
  (`recover_expired_outbox`) and a backlog gauge (REL-002/REL-004).

**Advanced execution (PRD 5)**
- Execution profiles (`execution_profile=`) and resource requirements
  (`resources={...}`) on tasks; workers advertise `profiles=` / `resources=`;
  mismatched messages are requeued, never claimed (EXE-001/EXE-005).
- Queue-wait deadlines (`queue_wait_timeout=`): over-aged invocations become
  `TIMED_OUT` without executing (new `QUEUED → TIMED_OUT` transition).
- Soft timeouts (`soft_timeout=`): warning-only, emits `TaskSoftTimedOut`.
- Opt-in execution checkpoints (`checkpointing=True`) with
  `context.checkpoint.save/load` persisted through the backends; versioned
  payloads; atomic upserts (EXE-004).
- Worker capability registry: profiles/resources recorded on `WorkerRecord`;
  `autoscaling_snapshot()` exposes queue depth, pending/active counts and
  worker capacity to any autoscaler (PRD 10.3).

**Reliability (PRD 8)**
- Circuit breakers (`taskflow.reliability.circuit`): CLOSED/OPEN/HALF_OPEN
  with thresholds, recovery timeout, shared registry, declarative per-task
  config via `circuit_breaker=`; open circuits fail fast (PRD 8.3).
- Poison-message detection: consecutive identical error signatures stop
  retries regardless of policy; threshold configurable per task
  (`poison_threshold=`) or globally (`poison_threshold_default`) (REL-007).
- Dead-letter management: classification (exhausted/poison/queue-wait/
  unknown-task), payload snapshots, archive/discard/retry-with-modified-args,
  bulk retry and JSON export (PRD 8.4).
- Append-only audit log across all four persistence backends; every manual
  intervention (retry, cancel, schedule mutation, dead-letter ops, workflow
  ops, replay) is recorded with actor/target/details (REL-008, SEC-005).

**Workflow engine (PRD 6)**
- Saga orchestration: `compensation=` on steps; compensations persist and run
  strictly in reverse completion order; compensation outcomes are recorded
  (`compensated` / `compensation_failed`) (WF-007).
- Suspension: `wait_for_event=` steps persist the workflow in `suspended`
  state (no worker occupied); emitting the awaited event (or a manual
  `resume_workflow`) resumes it (WF-006).
- Node retry: `retry_workflow` (and `handle.retry()`) resets failed/skipped
  nodes without re-executing succeeded ones (WF-004).
- Map fan-out/fan-in: `map_over=[...]` runs one invocation per item and joins
  the ordered results (PRD 6.2).
- Workflow `version=` recorded on every execution document (WF-008).
- `workflow_graph()` serializable DAG view + CLI ASCII rendering (PRD 16.4).

**Event engine (PRD 7)**
- Application event layer (`taskflow.app_events`): durable event log on every
  backend, `@event_handler(...)` decorator (parentheses mandatory), routing
  by exact/`prefix.*`/glob, at-least-once delivery with retries,
  dead-lettered events, exactly-once consumer bookkeeping (`dedup=True`) and
  audited replay with dry-run and isolated destinations (EVT-001..006).
- `scheduler.emit_event(...)` bridges events to handlers, event-triggered
  schedules and suspended workflows.

**Administration & security (PRD 15 / 17)**
- RBAC (`taskflow.authz`): roles (administrator/operator/developer/viewer/
  tenant-administrator/tenant-operator), permission matrix, custom roles,
  tenant scoping; anonymous access denied by default (SEC-001/SEC-002).
- `AdminAPI` facade: every management operation declares its permission,
  audits its outcome and redacts declared sensitive kwargs (SEC-004).
- Payload redaction: `sensitive_args=` on tasks; `redact_mapping` honors
  declared keys in addition to heuristics and `SecretRef`.
- Diagnostics: `scheduler.diagnostics()` finds stalled invocations,
  unpublished outbox rows, unhealthy workers, queue backlogs and open
  circuit breakers (PRD 14.5).

**CLI (PRD 20)**
- New commands: `workflow list/inspect/graph/cancel/retry`,
  `dead-letter list/inspect/retry/discard/archive/export`, `diagnose`,
  `audit list`, `events list/replay`, `config show/validate`,
  `backend capabilities`, `plugins`, `task history`,
  `schedule preview/clone/disable/enable/recalc`.
- Destructive commands require `--yes` (PRD 20); exit codes preserved.

**Ecosystem**
- Extension discovery over the `taskflow.plugins` entry-point group with
  explicit, observable loading (`taskflow.extensions`, PRD 13.4).

### Changed
- `IntervalTrigger.next_fire_time` now guarantees a strictly-future fire even
  when `after` lands exactly on the grid (documented contract).
- Poison tracking uses message headers `x-taskflow-poison-signature/-count`.
- Schedule records gain `revision`, `overlap_policy`, `tenant`; invocations
  gain `schedule_id`/`scheduled_fire_time`; outbox records gain lease fields;
  dead letters gain classification/snapshot fields (all additive; SQLite
  migrates on open).

## [0.1.0] - 2026-11-30
