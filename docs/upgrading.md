# Upgrading from 0.3.0 to 0.4.0

The short version: stop **every** 0.3.0 process, back up the store, uninstall the
package `taskflow`, install `aiotaskflow`, and start 0.4.0 without editing your
`@schedule()` declarations. Do not run the two versions side by side.

**What was tested.** Small stores written by 0.3.0 (about 35 tasks, 16 schedules
and 6 workflows, some of them unfinished) were opened with a development version of
0.4.0, on SQLite, Redis 7 and PostgreSQL 16 (with a patched 0.3.0, see
[below](#postgresql)). All unfinished work ran to the end, no task was left `queued`,
`claimed` or `running`, and schedules kept their next run. Tasks that were running
when 0.3.0 was killed ran again. Larger stores were not tested. Try the upgrade on a
copy of yours first.

## Before

1. **Check the configuration of command-line processes.** 0.3.0 ignored some
   settings that now take effect, and accepted some that now stop the process. In
   an environment with 0.4.0 and the same `TASKFLOW_*` variables, run:

   ```bash
   taskflow --config taskflow.toml config validate
   taskflow --config taskflow.toml config show
   ```

   | Setting | 0.3.0 | 0.4.0 |
   | --- | --- | --- |
   | `backend` other than `memory` or `sqlite` | ran in memory, reported healthy | error |
   | `[taskflow.worker]` | ignored | applied; an unknown key is an error |
   | `TASKFLOW_*` variables | ignored | override the file, except `backend` and `sqlite_path` |
   | a value of the wrong type, such as `tick_interval = "2"` | unclear error | error that names the field |
   | `worker start` without `--queues` | queue `default` | configured worker queues, else `default_queue` |
   | `worker start --concurrency` above 10 | at most 10 tasks at once | the number you set |

   Check that the last one does not overload your database or the services your
   tasks call.

2. **Check the application code** against
   [behaviour changes](#behaviour-changes) and, if you have your own backend,
   [custom backends](#custom-backends).

3. **List work that 0.3.0 has already lost.** The upgrade does not repair it; see
   [what is not repaired](#what-is-not-repaired).

4. **Plan downtime.** All schedulers and workers are down together from the last
   stop to the first start. Fires that fall due meanwhile follow each schedule's
   misfire policy. A schedule with `misfire_policy="fire_all"` can then run up to
   `misfire_catchup_limit` fires (50 by default).

## During

1. Stop producers, then all schedulers, then all workers, with SIGTERM. Workers
   finish or hand back their tasks within `drain_grace` (30 s by default). Check
   that no 0.3.0 process is left.
2. Back up the store.
   - SQLite: copy the database file together with its `-wal` and `-shm` files.
   - Redis: take a snapshot (`BGSAVE`, or your provider's backup).
   - PostgreSQL: `pg_dump`.
3. Install 0.4.0 everywhere. The package is now named `aiotaskflow`; `import
   taskflow` and the `taskflow` command keep their names. **Uninstall the old
   package first**:

   ```bash
   pip uninstall taskflow
   pip install "aiotaskflow @ https://github.com/jymchng/taskflow/archive/refs/tags/v0.4.0.tar.gz"
   ```

   pip treats them as two packages that own the same files and does not warn. If
   you installed the new one first, uninstalling `taskflow` deletes its files:
   repair that with `pip install --force-reinstall --no-deps` and the same
   requirement. Change `taskflow` to `aiotaskflow` in requirements files, lock files
   and the dependencies of your plugins too, or pip fetches OpenStack's unrelated
   library of that name.
4. Start **one** scheduler. It updates the store when it connects:
   - SQLite: schema version 2 becomes 4. This adds a column and an index and
     rewrites no rows.
   - Redis: no conversion step.
   - PostgreSQL: see [below](#postgresql).

   Leave the new `retention_days` unset for this start. It deletes old finished tasks for
   good, and the first pass begins right after the scheduler starts.
5. Read its log for warnings about `@schedule()` declarations (next section), then
   start the other schedulers, the workers and the producers.

If you deployed the 0.3.0 Kubernetes example, delete its `taskflow-scheduler` and
`taskflow-worker` Deployments yourself. The new manifest has one Deployment named
`taskflow` and does not replace them. In the old one every pod had its own
in-memory store, so there is no data to move.

### PostgreSQL

As released, 0.3.0 cannot enqueue tasks or save schedules on PostgreSQL (every
call fails with `TypeError: tuple indices must be integers`). You need this section
only if you patched 0.3.0 or ran a development version.

The first start converts the JSON columns of `tf_checkpoints` and `tf_events` from
`JSONB` to `TEXT`. PostgreSQL rewrites both tables under an exclusive lock, so
nothing can read or write them meanwhile, and it needs free disk space for a second
copy and about as much again for the write-ahead log. With payloads of 250 bytes,
100,000 events took 2 s and 1,000,000 events 25 s. If it is interrupted,
the next start does it again. Your own SQL on these columns needs a cast, for
example `payload_json::jsonb ->> 'key'`.

Indexes on `tf_workflows` and `tf_invocations` are also added. Each blocks writes to
its table while it is built (0.6 s for 100,000 invocations).

## After

1. **Duplicate schedules.** 0.3.0 stored another copy of each `@schedule()`
   declaration on every scheduler start, and all copies fire. 0.4.0 stops adding
   them but never deletes any. If a scheduler warns that a declaration "was not
   applied", keep one of the listed schedules, delete the others with
   `taskflow schedule delete <id> --yes`, and restart one scheduler. Until then
   all copies keep running. See [Copies left by earlier
   versions](guides/scheduling.md#copies-left-by-earlier-versions).
2. **Do not change a declaration in the same release.** One with a new trigger cannot
   be matched to its old copies, so one more schedule is added and the old ones keep
   firing.
3. Look at failed tasks and dead letters: `taskflow task list --status failed` and
   `taskflow dead-letter list`. Payloads that are too large and arguments that
   cannot be read now show up there.
4. Check that `taskflow schedule list` shows the next runs you expect, above all
   for six-field cron expressions.
5. **Change passwords that 0.3.0 may have exposed**: the Redis password if you served
   `scheduler.health()` over HTTP, and the Redis or PostgreSQL password if your logs
   contain a "cannot reach" error. Delete dead-letter exports made with 0.3.0 that you no
   longer need; they contain all arguments in clear text.

(The `taskflow` command reads SQLite only. On Redis and PostgreSQL use the
`Scheduler` methods.)

## No rolling upgrade

Older processes do not take part in the new checks. While one of them runs:

- tasks and workflow steps can run twice (seen on all three backends);
- one-off runs that a 0.3.0 scheduler reaches late are dropped, also those that
  0.4.0 created;
- each start of a 0.3.0 scheduler adds copies of its `@schedule()` declarations;
- a cancelled task can still run, and a retry or dead letter can be lost;
- a task whose worker died can stay `queued` without a message and never run: 0.3.0
  acknowledges its redelivered message too early;
- on PostgreSQL, starting both versions at the same moment can deadlock.

In a test on Redis with both versions, 51 of 56 items ran the right number of times,
two ran twice and three one-off runs were dropped.

**Going back to 0.3.0** means restoring the backup from step 2; work done since then is
lost. 0.3.0 does open a store that 0.4.0 has used, but do not rely on that:

- tasks that were running when 0.4.0 was killed can be lost (in one test 1 on SQLite
  and 3 on Redis, of about 35);
- on Redis, tasks receive `datetime`, enum and dataclass arguments as strings and lists;
- it cannot read an argument that contains a dict with a `__tf` key, and is open to the
  code execution fixed in 0.4.0 again.

## Behaviour changes

Scheduling:

- **Six-field cron expressions** follow the schedule's timezone. They were
  evaluated in UTC, so their runs move for every other timezone. Five-field
  expressions already did this. The next run that 0.3.0 has stored stays at its old
  time; `taskflow schedule recalc <id>` moves it as well.
- **Composite triggers** whose cron or calendar member has a `ZoneInfo` ran that member in
  UTC. The first start gives the stored schedule of an `@schedule()` declaration its
  timezone and logs a warning with the next run; id, run count and pause stay. If several
  stored schedules fit, or two declarations of the task differ only in that timezone,
  nothing changes: they go on in UTC, and a warning names them and says which to delete.
  A timezone given as a name is not affected.
- A schedule whose next run cannot be computed is `paused`, with an error in the log. It
  was retried forever without running. Correct it, then resume it.
- When clocks go back, periodic expressions such as `*/30 * * * *` also run in the
  repeated hour. They paused for it.
- `schedule_once` and `enqueue_at` with a time in the past run at once, subject to
  the misfire policy. They never ran. A time without a timezone is read as UTC, as
  before, so a naive local time can now start a run immediately.
- **`@schedule(on_event=..., overlap_policy="queue")` raises `ConfigurationError`** when
  the application is imported. 0.3.0 accepted it without effect. Before you upgrade,
  change it to `allow`, which is what it did, or to `forbid`, `coalesce` or `replace`.
- Event-triggered schedules respect `max_runs`, `start_at`, `end_at` and the other overlap
  policies. They ran on every event, so check these settings: such a schedule may now
  run less often or complete. With several schedulers, the overlap policies need a
  shared `coordination` backend; the default one is in memory, and events that arrive at
  the same moment can then each start a run. See
  [events](guides/events.md#event-triggered-schedules).
- A schedule's first fire is no longer dropped when the scheduler reaches it late.
- `misfire_policy="fire_all"` runs the whole backlog. It ran only the latest fire
  when that one was within `misfire_grace_seconds`.

Tasks and workers:

- Cancelling a running task succeeds only if the attempt was asked to stop. For a task
  that runs in another process, `cancel()` returns `False` and `taskflow task cancel`
  exits with 1; they reported success although the task went on. A task that is claimed
  but has not started is now really cancelled, from any process.
- An idle worker can take up to `poll_timeout` (1 s by default) longer to stop.
- Arguments larger than `payload_max_bytes` (1 MB by default) are refused with
  `PayloadTooLargeError`. `enqueue()` accepted them.
- Tasks that run longer than `lease_seconds` (300 s) are no longer started a second
  time while they are healthy.
- A task whose stored arguments cannot be read, for example because a class was
  renamed, fails with that reason. List items for it have `arguments_error` set.
- `result()` of a timed-out task raises `TaskTimeoutError`, also when no error was
  stored, and may wait up to one second for a failed task's error.
- On Redis, `result()` works, also for results 0.3.0 stored, and arguments keep
  types such as `datetime`, `tuple` and `bytes`. Code that converted the strings
  itself must accept the real types.
- `worker start` and `scheduler start` end with exit code `3` when they had to leave a
  synchronous task running. Set `SuccessExitStatus=3` in your own systemd units; the
  ones in `deploy/systemd/` have it.
- Concurrency limits now also hold for tasks that run longer than 5 minutes, so a queue
  of such tasks can drain more slowly than before.

Workflows and events:

- A task without declared arguments that follows a `map_over` or `wait_for_event`
  step receives that step's result. A function that takes no parameters now fails
  with `TypeError`: give it one.
- `wait_timeout` is enforced. For a workflow that is already waiting, it starts when
  0.4.0 first sees it.
- A step with both a task and `wait_for_event` runs the task after the event.
- `run_workflow` cancels the workflow if it raises.
- `taskflow workflow retry` needs `--app`, the module that defines the tasks. Without it
  the command fails; it left the workflow `running` with nothing queued.
- Datetimes, `Decimal`, `UUID` and bytes in workflow inputs and event payloads keep
  their type. They arrived as strings.
- Two `@event_handler(..., dedup=True)` handlers for the same event type without a
  `name` raise `ConfigurationError` at registration. The second one never ran. Give
  the second one a `name`; the first keeps its history of handled events without
  one.
- On the memory backend, `list_workflows` returns dictionaries: use
  `item["status"]`, not `item.status`.

Security:

- Sensitive arguments show as `***` in every `AdminAPI` view, in
  `Scheduler.export_dead_letters()` and in `taskflow dead-letter inspect` and `export`. A
  script that read real values from there gets `***`: use `Scheduler.get_task()` or
  `list_dead_letters()` in your application instead.
- In a process where the task is not registered, all its arguments show as `***`. Pass
  `--app` with the module that defines it to `taskflow dead-letter inspect`,
  `dead-letter export` and `workflow inspect`. Import only modules you trust: `--app`
  runs their code.
- Keys such as `max_tokens` also count as sensitive, because the name contains `token`.
  Their numbers were shown before.
- A stored argument with a type tag that names anything but an enum, dataclass or
  pydantic model cannot be read any more; its task fails with that reason.
- `JSONSerializer.deserialize` raises `DeserializationError` for JSON that is nested too
  deeply. It raised `RecursionError`.

Python configuration:

- `WorkerConfig.from_dict` rejects unknown keys. `SchedulerConfig.from_env` rejects
  a boolean it does not recognise, which it read as false.

## Custom backends

Required for a persistence backend:

- `save_workflow_state()` takes `expected_revision=` and returns whether it saved.
  Workflows do not work without it.
- `list_workflows()` returns dictionaries, newest first.

Everything else is optional; without it the backend keeps the gaps of 0.3.0:

| Backend | Add | Prevents |
| --- | --- | --- |
| persistence | `renew_execution_lease()` | long tasks being started twice |
| persistence | `claim_invocation()` | a duplicate message taking a claimed task |
| persistence | `fenced_transitions` and `owner=` | a stale worker overwriting a newer result |
| persistence | `transition_effects` | lost dead letters, undone cancels |
| persistence | `save_scheduled_invocation()` | a one-off run without its schedule |
| persistence | `compare_and_save_schedule()` | overwriting a concurrent schedule change |
| persistence | `iter_workflows()` | events missing some suspended workflows |
| persistence | `InvocationFilter.statuses` | `overlap_policy` missing an active run behind 50 finished ones |
| persistence | `retention` | nothing; without it `retention_days` has no effect |
| queue | `fenced_claims` and `claim=` | a stale worker acknowledging a message it lost |
| coordination | `limit_hint` in `record_and_count()` | waiting tasks using up a sliding-window limit |
| coordination | `lease_set_renew()`, `lease_set_try_add()` | tasks over 5 minutes exceeding a concurrency limit |

Declare a capability only if the backend does the whole of it atomically. See
[custom backends](development/custom_backend.md) for the contracts and the test
suites. The built-in PostgreSQL queue now raises `MessageNotFoundError` when it
rejects a message that is not in flight, like the other backends.

## What is not repaired

0.4.0 stops these losses but does not guess what to do with old ones, because the
work may be long out of date.

| Left by 0.3.0 | How to find it | What to do |
| --- | --- | --- |
| A one-off run that was dropped because the scheduler was late | `taskflow schedule list --status completed --json`: `run_count` is 0. Its task stays `scheduled` | cancel the task; enqueue the work again if it is still needed |
| A one-off run whose time had passed when it was created, or that was paused | see [One-shot runs stuck](guides/scheduling.md#one-shot-runs-stuck-since-an-earlier-version) | resume or delete the schedule |
| Tasks that are `queued` without a message: 0.3.0 lost some when a worker died, and its command line lost retries and schedule fires on SQLite | `taskflow task list --status queued` lists tasks while `taskflow queue inspect <queue>` shows `ready`, `delayed` and `in_flight` all 0 | cancel them and enqueue again; `task retry` refuses a queued task |
| Duplicate schedules | the warning at start | see [After](#after) |
| A workflow stuck on an empty `map_over` | `taskflow workflow list --status running` | cancel it and start it again |
| Values whose type Redis or a workflow already lost | not marked | nothing; they stay strings and lists |

`taskflow diagnose` does not report queued tasks without a message.

## If you already run `main`

The web console, remote submission, notifications, the installer, the Docker image
in the repository root and adaptive concurrency are new in 0.4.0. If you used them
from a development version:

- The package name changes for you too: `pip uninstall taskflow`, then install the
  checkout again. `scripts/install.sh` does this itself.
- With several schedulers on SQLite or PostgreSQL, stop all processes for this
  upgrade too.
- PostgreSQL: the [conversion](#postgresql) applies to you.
- With `TASKFLOW_WEBADMIN_API_TOKEN` set, every request that changes something needs the
  token, not only submissions. Scripts that create, edit, delete, pause, resume or run
  schedules without it get `401`: send `Authorization: Bearer <token>`. In the browser,
  save the token once under Settings. See [API token](web-console.md#api-token).
- `DELETE /api/submissions/{id}` answers `409 not_cancellable` for a running task that
  was not asked to stop, for example because another process runs it. It answered 200.
- Editing a paused schedule in the console, or with `PATCH /api/schedules/{id}`, keeps it
  paused unless you send `"enabled": true`. `"max_runs": null` clears the limit also when
  a trigger is sent with it.
- The console refuses request bodies above three times `payload_max_bytes` plus 64 KiB
  with `413 payload_too_large`.
- Without a token, the console answers only to `localhost` and IP addresses. If you open it
  under another name, such as a proxy's or a Docker service's, list the name in
  `TASKFLOW_WEBADMIN_ALLOWED_HOSTS`. Others get `400 host_not_allowed`. See
  [Host names](web-console.md#host-names).
- `RemoteClient` no longer sends its token on when it is redirected to another server.
- The console API returns 422 for invalid queue names and for numbers and dates out
  of range. Submissions report a bad queue name as `validation_error`, no longer as
  `invalid_submission`.
- `worker_adaptive_concurrency` can now reach `worker_max_concurrency` (64 by
  default). It was capped at `worker_concurrency`.
