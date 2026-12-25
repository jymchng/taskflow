# Changelog

All notable changes to taskflow are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
versions follow [Semantic Versioning](https://semver.org).

## [Unreleased]

## [0.4.0] - unreleased

<!-- Release checklist: set the date here and in docs/RELEASES.md. A late entry goes
under the area it belongs to; describe the change from 0.3.0, not from `main`. -->

Web console, remote submission, notifications and an installer, and many fixes for
lost, stuck and repeated tasks. **Not strictly additive**: read
[docs/upgrading.md](docs/upgrading.md) before upgrading, and do not run 0.4.0 next to
0.3.0 on one store.

### Upgrade first

- **The package is named `aiotaskflow`.** `import taskflow`, the `taskflow` command
  and the `TASKFLOW_*` variables stay. Uninstall `taskflow` before installing
  `aiotaskflow`, and change the name in requirements and in the dependencies of
  plugins: `taskflow` on PyPI is OpenStack's unrelated library.
- **Six-field cron expressions change their fire times** for schedules in a timezone
  other than UTC; see Scheduling below.
- **Composite triggers with a `ZoneInfo` on a cron or calendar member** change their fire
  times; see Scheduling below.
- **Configuration that was ignored now applies**, or stops the process if it is
  invalid; see Configuration and command line below.
- **Custom persistence backends must implement** `expected_revision` and the return
  value of `save_workflow_state()`; see Custom backends below.

### Security

- **Code execution through task arguments (SQLite).** A dict in the arguments of a task
  or schedule could contain a `__tf` key and so call any importable function when the
  record was loaded. If you pass data from outside as arguments, such as a parsed JSON
  body, upgrade now. Such a dict is now stored and returned as data, and stored type
  tags can only build enums, dataclasses and pydantic models. PostgreSQL was affected
  only with your own connection pool that uses `dict_row`. With an import allow list
  configured, task results had the same problem.
- **Redis and PostgreSQL passwords in reports and errors.** `scheduler.health()` returned
  the Redis URL with its password, and the "cannot reach" errors of both backends
  contained theirs. They now show `***`. Change passwords that a health endpoint or your
  logs may have exposed.
- **Sensitive arguments are hidden everywhere they are shown.** `AdminAPI.inspect_task`
  hid only strings passed by keyword. `AdminAPI.list_tasks`, `list_schedules` and
  `list_dead_letters`, `Scheduler.export_dead_letters`, and `taskflow dead-letter
  inspect` and `export` hid nothing. All of them now show arguments declared in
  `sensitive_args`, or named like a password or token, as `***`, whatever their type and
  however they were passed.
  - **Exports contain `***`** and cannot be used to restore arguments.
  - If a task is not registered in the process, all its arguments show as `***`. On the
    command line, name the module that defines it with the new `--app` option.
  - `taskflow workflow inspect` works the same for steps and compensations. It always
    hides workflow inputs, mapped items and event payloads.
  - `Scheduler.list_tasks`, `get_task`, `list_dead_letters` and `get_workflow` still
    return the stored values.

### Added

#### Web console and remote submission

- Web console (`taskflow web serve`, extra `web`): dashboard, schedules with an
  editor, runs with live status, submissions, workflows with their step graph, and
  the JSON API behind them with an OpenAPI document. With
  `TASKFLOW_WEBADMIN_API_TOKEN` set, every change needs the token; viewing schedules,
  runs and workflows does not. Without a token it answers only to `localhost` and IP
  addresses; list other names in `TASKFLOW_WEBADMIN_ALLOWED_HOSTS`. An edit keeps a paused schedule paused, and
  `"max_runs": null` in a `PATCH` clears the limit. The package and the Docker image
  hold the API only; build the pages from `web/`. See `docs/web-console.md`.
- Remote submission: `RemoteClient` and `taskflow remote` submit tasks to a running
  console over HTTP, follow them and cancel pending ones. See
  `docs/remote-submission.md`.

#### Installation

- `scripts/install.sh` installs the CLI on a machine without Python, from a checkout
  or from a release tag on GitHub, for one user or with `--system` for all. See
  `docs/installation.md`.
- A Dockerfile and Compose file for the console in the repository root. See
  `docs/deployment/docker.md`.

#### Scheduling, tasks and events

- `SchedulerConfig.retention_days` (`TASKFLOW_RETENTION_DAYS`) permanently deletes tasks,
  with their attempts, results and checkpoints, that many days after they finished. Off
  by default; when it is set, the first pass starts right after the scheduler does. Failed
  tasks stay until their dead letter is retried or discarded. Tasks that an unfinished
  workflow, a one-off schedule or an idempotency key still needs are kept too. See
  `docs/guides/reliability.md`.
- Notifications about task and schedule events by Discord, Telegram and email, with
  `taskflow notify` to test a channel. See `docs/notifications.md`.
- `scheduler.subscribe()` for in-process events: exact types, wildcard topics such as
  `task.*`, filters and replay. Workflow steps and scheduler start and stop emit
  events too. See `docs/guides/events.md`.
- Workers can adapt their concurrency to the load (`worker_adaptive_concurrency`, up
  to `worker_max_concurrency`). See `docs/guides/workers.md`.
- Steps can be added to a running workflow: `WorkflowHandle.add_step()`.
- `@schedule(key=...)` names a declaration, so that it can be changed without adding
  a second schedule. `schedule_interval()` accepts `jitter=` and `align_to=`.
- `@task(poison_signature=...)` and `SchedulerConfig.poison_signature_default` decide
  which consecutive failures count as identical. See
  `docs/guides/advanced-reliability.md`.
- `Scheduler.get_engine_stats()` and `Scheduler.health()` report tick timing and the
  reasons for skipped and late runs, and each tick writes one structured log line (at
  `DEBUG` when it did nothing).
- `SchedulerConfig.dispatch_batch_size` (default `100`): how many due schedules one
  tick claims.
- `WorkerConfig.from_env()`.
- `taskflow doctor` checks the `web` and `tracing` extras.

### Changed

- `payload_max_bytes` applies to every path that creates work. Larger arguments are
  refused with the new `PayloadTooLargeError` (a `SerializationError`). It was only
  checked on schedule fires, where a refused fire was retried forever; that is now
  recorded as a `FAILED` run. See `docs/guides/tasks.md`.
- Two `@event_handler(..., dedup=True)` handlers for one event type without a `name`
  raise `ConfigurationError` at registration. They shared one identity, so the second
  never ran. Existing identities are unchanged.
- A workflow step without declared `args` after a `map_over` or `wait_for_event` step
  receives that step's result as its first argument.
- `handle.result()` of a timed-out task without a stored error raises
  `TaskTimeoutError`.
- `list_workflows` returns the newest workflow first in a stable order on every
  backend, and documents (dicts) also on the memory backend. On Redis, workflows
  started by an earlier version have no creation time and are listed last.
- Cancelling a running task reports success only if the attempt was asked to stop. For a
  task that runs in another process or is just finishing, `cancel()` now returns `False`
  and `taskflow task cancel` exits with `1` and says why. Scripts that relied on exit
  code `0` must change; the task itself behaves as before.
- `bulk_retry_dead_letters` retries a run with several open dead letters once, goes on
  after an entry that cannot be retried, and lists those in `failed` on the returned
  list. It stopped with `ConfigurationError`.

### Fixed

#### Tasks and workers

- Tasks that run longer than `lease_seconds` (300 s by default) are no longer marked
  lost and started again while healthy: heartbeats renew the lease of the execution
  as well as that of the message.
- Tasks that were running when their worker crashed, or that outlived `drain_grace`,
  are no longer lost. See `docs/architecture/guarantees.md`.
- A worker that lost its lease can no longer overwrite the outcome of the worker that
  took over, nor acknowledge, requeue or keep leasing its message.
- A retry is no longer lost when the worker dies between recording the failure and
  requeueing the task. A message that finds its task without a running attempt starts
  it again, which also frees tasks stranded earlier if their message still exists.
- A task that fails finally gets exactly one dead letter. It could have none after a
  crash, or two.
- Cancelling a task while its worker submits a retry, or a `schedule_once` run just as
  it fires, can no longer be undone.
- Several schedulers on one SQLite or PostgreSQL store no longer relay each message
  once per scheduler, and a duplicate message can no longer take a claimed task from
  a live worker. Together these could run a task twice.
- Queue, global and task concurrency slots are given back however an attempt ends.
  Attempts that failed or were stopped while waiting for a rate limit kept them, which
  could stop a queue until a restart.
- A `sliding_window` rate limit lets waiting tasks run once the window has room; their
  own polls counted as events. Limits with different windows no longer erase each
  other's history on SQLite and PostgreSQL, and concurrent tasks can no longer exceed
  one on PostgreSQL.
- `max_concurrency`, `queue_limits` and `global_concurrency` hold for tasks that run
  longer than 5 minutes; on SQLite, Redis and PostgreSQL more tasks than allowed ran.
  Many waiting tasks no longer keep each other from getting a free slot.
- Stopping no longer waits without a limit. `worker start` and `scheduler start` end
  with exit code `3` if a synchronous task still runs after draining, once their tasks
  are requeued; systemd units should set `SuccessExitStatus=3`. `Scheduler.stop()`
  returns although an async task suppresses cancellation.
- SQLite: blocking synchronous tasks no longer hold up the store. When they filled the
  thread pool they shared with it, leases were not renewed.
- `cancel()` reaches a running task on its sixth or later attempt. A task that a worker has
  claimed but not started, for example while it waits for a concurrency slot, is cancelled
  from any process; it was reported as cancelled and ran all the same.
- `Worker.stop()` returns only once the worker has stopped claiming; a poll in progress
  could still claim a message after it. A result that is being saved when `drain_grace`
  ends gets up to 5 more seconds; interrupting it left the task `succeeded` without a
  result.
- A child process that dies no longer makes every later process task fail, nor the
  others running at that moment. See `docs/guides/tasks.md`.
- A manual retry whose enqueue fails puts the run back to `failed` or `timed_out`
  instead of leaving it `queued` without a message.
- `handle.result()` no longer loses the error type and traceback of a task that failed
  a moment earlier.
- Arguments that cannot be read, for example because a class was renamed, no longer
  break lists of tasks and schedules: such records have `arguments_error` set. A
  worker fails the task instead of never finishing it.
- Reusing an idempotency key that expired, but was not cleaned up yet, no longer raises
  `IntegrityError` on SQLite or stops deduplicating on PostgreSQL. On Redis, concurrent
  callers can no longer both be the first.
- `scheduler.diagnostics()`, `taskflow diagnose` and `scheduler.autoscaling_snapshot()`
  report how many messages each queue holds. The number was always `None`.
- Emitting a lifecycle event outside a running event loop no longer warns that a
  "coroutine was never awaited".

#### Scheduling

- Six-field cron expressions are evaluated in the schedule's timezone, not in UTC.
- `@schedule()` declarations no longer add another copy of their schedule to a
  persistent store on every start. Existing copies are reported, never deleted: see
  "Copies left by earlier versions" in `docs/guides/scheduling.md`.
- One-shot runs (`schedule_once`, `enqueue_at`) are no longer lost when their time has
  passed or passes while they are saved, when they are paused, resumed or rescheduled,
  or when the process dies while it saves them. See "One-shot runs stuck since an
  earlier version" in `docs/guides/scheduling.md`.
- The first fire of a schedule is no longer lost when the engine reaches it late; it
  follows the misfire policy.
- `misfire_policy="fire_all"` runs the whole backlog also when the latest missed fire is
  within the grace window. Catch-up stops at `end_at`, and no policy runs more than
  `max_runs`.
- Editing, resuming or rescheduling a schedule no longer skips the next run, overwrites
  a concurrent change or repeats a run, and an edit that is refused changes nothing.
  `taskflow schedule recalc` waits for a `start_at` that is still ahead.
- A schedule no longer runs once after its `end_at`.
- Event-triggered schedules (`@schedule(on_event=...)`) stop at `max_runs` and count their
  runs correctly, also with simultaneous events and several schedulers. They respect
  `start_at`, `end_at` and `overlap_policy`; they ran on every event. Beyond 500 active
  schedules, some were never found. `overlap_policy="queue"` with `on_event` had no effect
  and now raises `ConfigurationError`. See `docs/guides/events.md`.
- Daylight saving time: when clocks go back, periodic expressions such as
  `*/15 * * * *` run through both passes of the repeated hour. When clocks go forward,
  cron expressions and calendar rules no longer lose a fire.
- Jittered intervals no longer lose runs that were shifted by more than
  `misfire_grace_seconds`, nor those of composite triggers.
- The last run of a cron expression with a year field is no longer lost, nor is a due run
  whose trigger fails to compute the run after it. A schedule whose next run cannot be
  computed is `paused` with an error in the log, instead of being retried forever.
- A cron or calendar member of a composite trigger keeps its timezone when it is given as a
  `ZoneInfo`. It ran in UTC. The schedule that 0.3.0 stored for such an `@schedule()`
  declaration gets the timezone on the first start, with a warning in the log. If it cannot
  be told apart from others, nothing changes and the warning names them. A `tzinfo` without
  a name raises `ValueError`.
- A long exclusion in a composite trigger, such as twelve days of a schedule that runs
  every minute, no longer ends the schedule for good.
- Calendar rules with explicit dates more than five years ahead run.
- `overlap_policy` sees an active run also when 50 newer ones have finished; the policy was
  ignored then.
- Composite `and` triggers end when a member has no more fires; they raised
  `AttributeError` and the schedule was retried forever. Exclusions of a nested
  composite are respected.

#### Workflows and application events

- Concurrent step completions no longer enqueue steps, map members or compensations
  more than once, and a crash in between is recovered. Stop all schedulers and workers
  for the upgrade.
- A `map_over` step over an empty collection succeeds instead of never finishing.
- `wait_timeout` is enforced. A `wait_for_event` entry step suspends the workflow, a
  step with both a task and `wait_for_event` runs the task after the event, and an
  event for another wait step is not lost. This also applies to workflows that are
  already suspended.
- `emit_event` reaches every suspended workflow; it looked at 500 at most.
- Workflow inputs, step arguments, map items and event payloads keep their types.
  Datetimes, bytes, `Decimal` and `UUID` arrived as strings, tuples as lists.
- `run_workflow` cancels the workflow when it raises. Cancelling marks unfinished steps
  `cancelled` and also stops a step that is just being enqueued.

#### Redis

- `handle.result()` works; every result failed with `ConfigurationError`. Results stored
  by earlier versions become readable.
- Tasks receive their arguments with the types they were sent with. Datetimes, tuples,
  bytes, sets, `Decimal`, `UUID` and `SecretRef` arrived as strings or lists. See
  `docs/backends/redis.md`.
- A client that dies while requeueing a message, relaying the outbox or recovering a
  task no longer loses it.
- Paused, disabled, completed or leased schedules no longer starve due ones.
- A workflow is listed only under its current status.
- Queue counts are read as one snapshot. A queue that held work could look empty, for
  example to an autoscaler that uses `taskflow queue inspect`.
- A timeout or missing permission while connecting is reported as such, not as "Lua
  scripting is not available".

#### PostgreSQL

- The backend works: in 0.3.0 every enqueue and schedule save failed with `TypeError`,
  delayed messages never became due, and `PostgresCoordination` had no `connect()`.
- Checkpoints that are not a JSON object load again, and NaN, infinity and `"\u0000"`
  can be saved. The checkpoint and event JSON columns become `TEXT` on the first
  connect; see `docs/backends/postgres.md` before upgrading a large event log.
- A coordination lock or `token_bucket` rate limit that several processes use for the
  first time at the same moment works. More than one could get the lock, and together they
  could take more than the capacity.
- Starting an instance no longer fails with `deadlock detected`, or makes others fail,
  while they start or work. On an up-to-date database it takes no table locks.

#### Configuration and command line

- With `backend = "sqlite"`, worker retries, `task retry`, `dead-letter retry` and
  schedule fires go to the configured database. They went to an in-memory queue, which
  left tasks `queued` forever. `queue_limits`, `global_concurrency` and
  `rate_wait_timeout` apply there too.
- Commands apply `TASKFLOW_*` variables, and `worker start` applies
  `[taskflow.worker]`; both were ignored. Precedence is flag, environment, file,
  default. `backend` and `sqlite_path` come from the file only. See `docs/cli.md`.
- A `backend` other than `memory` or `sqlite`, and an unknown key in
  `[taskflow.worker]`, are errors. The first silently ran in memory.
- `worker start` without `--queues` consumes the configured worker queues, else
  `default_queue`, not always `default`. Its concurrency is no longer capped at 10.
- `workflow retry` and `events replay` take `--app`, the module with the tasks and
  handlers; without it they had nothing to run. `workflow retry` now fails and leaves
  the workflow unchanged when a task is not registered, like `Scheduler.retry_workflow`.
- `--json` before the subcommand works for every command that prints data.
- `SchedulerConfig.from_env()` reads dict fields such as `TASKFLOW_QUEUE_LIMITS` as JSON
  and rejects booleans it does not recognise, which it read as `false`.

#### Deployment and documentation

- `deploy/docker-compose.yml` builds and starts, and its scheduler and workers share one
  database. `deploy/k8s/taskflow.yaml` runs both in one pod on a persistent volume
  instead of a separate in-memory store per pod.
- The examples in the documentation were run against the code and the wrong ones
  corrected.

#### Custom backends

Required for persistence: `save_workflow_state()` takes `expected_revision` and returns
whether it saved, and `list_workflows()` returns documents, newest first. The rest is
optional, and without it a backend keeps the gaps of 0.3.0. See
`docs/development/custom_backend.md`.

- Persistence: `renew_execution_lease()`, `claim_invocation()`,
  `save_scheduled_invocation()`, `compare_and_save_schedule()`, `iter_workflows()`,
  `InvocationFilter.statuses`, and the capabilities `fenced_transitions`,
  `transition_effects` and `retention`.
- Queue: the capability `fenced_claims`, with `claim=` on `acknowledge()` and
  `reject()`. The PostgreSQL queue raises `MessageNotFoundError` when it rejects a
  message that is not in flight, like the others.
- Coordination: honour `limit_hint` in `record_and_count()`, and add `lease_set_renew()`
  and `lease_set_try_add()`.

### Performance

- An idle scheduler tick no longer asks the store for due schedules: 0.43 ms -> 0.004 ms
  CPU with 1,000 schedules. Changes by other processes are picked up within
  `SchedulerConfig.due_index_refresh_interval` (default `5.0` s).
- Redis: an idle claim no longer scans the keyspace: 163 ms -> 0.2 ms with 100,000 other
  keys. One claim every 10 seconds still does, for messages of earlier versions.
- Redis: lists of invocations, events, dead letters and schedules are read in pipelines. A
  page out of 100,000 invocations took 100,002 round trips and takes 3 without a filter.
- The check behind `overlap_policy` reads unfinished runs only, so it no longer slows down
  with every finished task.
- Redis: recovery of crashed workers looks up unfinished tasks and a limited number of
  other keys per pass. It read every stored execution every 5 seconds.
- PostgreSQL: `overlap_policy` looks up the runs of a schedule by index instead of
  scanning all invocations twice on every fire. The first start builds the index.
- Starting a workflow takes one write transaction less.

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
