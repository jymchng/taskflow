# Guides: scheduling

The examples on this page build on each other and run in order. They start from
one task and one started scheduler (inside `async` code):

```python
from taskflow import Scheduler, schedule, task

@task(name="reports.build")
async def build_report(report_id: int = 0) -> int:
    return report_id

scheduler = Scheduler()
scheduler.register(build_report)
await scheduler.start()
```

## One-shot

```python
from datetime import UTC, datetime, timedelta

tomorrow = datetime.now(UTC) + timedelta(days=1)
handle = await scheduler.schedule_once(build_report, run_at=tomorrow, report_id=1)
handle = await scheduler.enqueue_at(build_report, at=tomorrow, report_id=2)
handle = await scheduler.enqueue_at(build_report, datetime=tomorrow, report_id=3)
```

`schedule_once`/`enqueue_at` create the invocation record immediately (status
`scheduled`) and a persisted one-shot schedule that dispatches it at `run_at`
— durable across restarts, with misfire policy applied if the time passes
while the scheduler is down.

A `run_at` that has already passed runs at once. The misfire policy applies here
too: with `misfire_policy="skip"`, a `run_at` older than `misfire_grace_seconds`
is dropped and the invocation becomes `cancelled`. Naive datetimes are read as
UTC, not local time.

### One-shot runs stuck since an earlier version

Earlier versions never ran a one-shot whose `run_at` had passed when it was
stored, or that was paused and resumed, or rescheduled without a later time. Its
schedule stayed `active` without a next run and its invocation `scheduled`. They
are not run automatically after an upgrade, because the work may be long out of
date. Decide for each one:

```python
offset = 0
while (page := await scheduler.list_schedules(status="active", offset=offset)).items:
    for record in page.items:
        if (
            record.trigger.get("type") == "once"
            and record.next_run_at is None
            and record.last_run_at is None
            and "invocation_id" in record.options
        ):
            print(record.id, record.task_name, record.trigger["run_at"])
            # Run it now (once, also with several schedulers; "skip" cancels it):
            #   await scheduler.resume_schedule(record.id)
            # Or drop it:
            #   await scheduler.task_handle(record.options["invocation_id"]).cancel()
            #   await scheduler.delete_schedule(record.id)
    offset += len(page.items)
```

`taskflow schedule resume <id>` does the same. In the web console, pause the
schedule first, then resume it.

Version 0.3.0 and earlier also dropped a one-shot that the scheduler reached more
than about a second late, for example because none was running at `run_at`. Its
schedule is `completed` although nothing ran, and its invocation stays
`scheduled`. Resuming such a schedule does nothing. Find them with:

```python
offset = 0
while (page := await scheduler.list_schedules(status="completed", offset=offset)).items:
    for record in page.items:
        if (
            record.trigger.get("type") == "once"
            and record.run_count == 0
            and record.last_run_at is not None
            and "invocation_id" in record.options
        ):
            run = await scheduler.persistence.get_invocation(record.options["invocation_id"])
            if run is not None and run.status.value == "scheduled":
                print(run.id, run.task_name, record.trigger["run_at"])
                # Give up the old run, so that nothing waits for it any longer:
                #   await scheduler.task_handle(run.id).cancel()
                # And if the work is still needed, enqueue it as a new run:
                #   await scheduler.enqueue(run.task_name, *run.args, queue=run.queue, **run.kwargs)
    offset += len(page.items)
```

Earlier versions could also leave a `scheduled` invocation without any schedule,
if the process died while `schedule_once` was saving. Nothing can fire it, and it
looks the same as one whose schedule was deleted on purpose, so it is not
repaired. Cancel it, and enqueue the work again if it is still needed.

## Intervals: fixed-rate vs fixed-delay

```python
await scheduler.schedule_interval(build_report, every=60.0, fixed_rate=True)   # grid anchored at start
await scheduler.schedule_interval(build_report, every=60.0, fixed_rate=False)  # measured from last fire
await scheduler.schedule_interval(build_report, every=60.0, max_runs=10,
                                  start_at=tomorrow, end_at=tomorrow + timedelta(hours=1))
```

- **fixed_rate**: fires land on `anchor + n*every` (anchor = `start_at` or
  creation time). Late engines do not shift the grid; missed ticks are
  misfires.
- **fixed_delay**: next fire = previous fire + interval; slow runs push
  subsequent fires later, never accumulating backlog.

## Cron

```python
await scheduler.schedule_cron(build_report, cron="0 3 * * *", timezone="Asia/Singapore")
await scheduler.schedule_cron(build_report, cron="0 */6 * * *")
```

Five-field expressions with ranges, steps, lists, month/weekday names, the
cron dom/dow OR rule, and timezone-aware evaluation. Six-field/extended syntax
delegates to croniter when `aiotaskflow[cron]` is installed; it follows the same
timezone and DST rules.

When clocks change, each instant fires at most once:

| Clocks | Expression | Behaviour |
|---|---|---|
| Forward (02:00 → 03:00) | `30 2 * * *` | the skipped time runs one shift later, at 03:30 (fold=0 semantics) |
| Back (02:00 → 01:00) | `*/15 * * * *`, `0 * * * *`, `*/30 1 * * *` | runs through both passes of the repeated hour |
| Back (02:00 → 01:00) | `30 1 * * *`, `0,30 1 * * *` | fixed local times fire once, in the first pass |

An expression runs through both passes when its minute or hour field starts
with `*`, or its hour field covers the whole day (the vixie-cron convention).
Use `timezone="UTC"` for schedules that must ignore clock changes.

## Calendar rules

```python
from datetime import date, time
from taskflow.scheduler.calendar import CalendarRule

await scheduler.schedule_calendar(build_report, rule=CalendarRule.on_weekdays(
    ["mon", "tue", "wed", "thu", "fri"], [time(9, 0)]))
await scheduler.schedule_calendar(build_report, rule=CalendarRule.monthly(1, [time(6, 0)]))
await scheduler.schedule_calendar(build_report, rule=CalendarRule.nth_weekday_of_month(
    -1, "fri", [time(17, 0)]))
await scheduler.schedule_calendar(build_report, rule=CalendarRule.on_dates(
    [date(2099, 12, 31)], [time(23, 0)]))
```

Clock changes follow the rules for fixed cron times above: a skipped time runs
one shift later (02:30 at 03:30), possibly after a later configured time, and a
repeated time fires in the first pass only. Composite triggers inherit the rules
of their members. Intervals, including `align_to`, count elapsed time and are
not affected.

Rules such as `monthly` or `nth_weekday_of_month` are searched for about five
years ahead. A combination that matches less often is taken to have no more runs.
Dates given with `on_dates` have no limit.

Custom providers: subclass or compose `CalendarRule` (or register a new
trigger type in `scheduler/triggers.py`).

## Misfire handling

When executions are missed (scheduler down, backlog), each schedule applies
its `misfire_policy`:

| Policy | Behaviour |
|---|---|
| `skip` | drop missed fires; jump to the next future fire |
| `fire_once` (default) | coalesce everything missed into one execution now |
| `fire_latest` | run only the most recent missed fire |
| `fire_all` | run every missed fire, capped by `misfire_catchup_limit` (latest kept, see below) |

A fire within `misfire_grace_seconds` of its scheduled time is normal
operation, not a misfire. The policy also covers a schedule's very first fire:
if the engine reaches it late (for example after a restart), it is resolved
like any other. A one-shot dropped by `skip` has its invocation `cancelled`.
A one-shot invocation that was already started or cancelled is not dispatched
again. Configure globally
(`SchedulerConfig.misfire_*`) or per schedule (`misfire_policy=`).

`fire_all` runs every fire since the schedule's due time, also when the newest is
within the grace window. Limits:

- **`misfire_catchup_limit`** (default 50): the latest fires run. Older ones are
  dropped for good, not deferred to a later tick, and counted in the engine's
  `misfires` and `skipped_by_reason["misfire:fire_all"]`.
- **`max_runs`**: catch-up only uses the runs that are left, on the latest fires.
- **`end_at`**: fires after it are not caught up (they never run, under any policy).

Several schedulers do not repeat each other's catch-up: one claims the schedule
and dispatches its backlog. If a dispatch fails, the retry continues from that
fire. Delivery stays at-least-once: a scheduler that crashes mid-backlog, or
takes longer than `scheduler_lease_seconds`, can cause fires to be dispatched again.

## Managing schedules

```python
hourly = await scheduler.schedule_interval(build_report, every=3600.0)
await hourly.pause()          # scheduler.pause_schedule(id)
await hourly.resume()         # continues with the next run that is still ahead
await hourly.reschedule(trigger={"type": "cron", "expression": "0 5 * * *"}, timezone="UTC")
record = await scheduler.get_schedule_record(hourly.id)   # raw record
page = await scheduler.list_schedules(status="active")
await hourly.cancel()         # status completed; no further fires
await hourly.delete()
```

Pausing and resuming does not move a run that is still ahead. Runs missed while
the schedule was paused are skipped, whatever its misfire policy; only a one-shot
that came due in the meantime still runs (see [One-shot](#one-shot)). If `end_at`
leaves no further run, `resume()` completes the schedule instead. `reschedule()`
activates a paused schedule; an edit in the web console keeps it paused. The next
run is computed anew, from now, only if the trigger, timezone or `start_at`
changed.

Persisted schedules survive restarts (durable backends): on startup the engine
re-claims due schedules and applies misfire policies to the time it was down.

## Declaring schedules in code

```python
@schedule(cron="0 3 * * *", key="nightly")
@schedule(every=3600.0)
@task(name="reports.refresh")
async def refresh_reports(): ...

scheduler.register(refresh_reports)   # before scheduler.start()
```

`scheduler.start()` gives every `@schedule()` declaration of a registered task
one stored schedule. Restarts and several schedulers starting together do not
add more: the write is atomic in the memory, SQLite, Redis and PostgreSQL
backends. Processes with `engine_enabled=False` do not apply declarations.

**What identifies a declaration.** The task name plus `key=`. Without a key, a
declaration is recognised by its content, so reordering is safe, and otherwise
by its position among the task's keyless declarations. If you edit, add and
remove several keyless declarations of one task in the same release, a new one
may take over the state of an old one, or the old one may be left behind; use
`key=` where that matters. Renaming the task starts from scratch.

**Two identical declarations** on one task share one schedule, and a warning is
logged. Give them different keys to keep both.

| On start | Effect on the stored schedule |
|---|---|
| Declaration unchanged | Nothing is written: pause, run count, next fire and console edits stay. |
| Declaration changed | Only the changed fields are updated. The next fire is recomputed only if the trigger, timezone or `start_at` changed. A one-shot that is overdue still fires once. A paused, disabled or cancelled schedule stays so; one that ended by itself (`max_runs`, `end_at`, one-shot fired) resumes if the change allows more runs. |
| Edited in the console or API | The edit stays until the code changes that same field; then the code wins. |
| Deleted in the console or API | It is created again. Pause it, or remove the declaration. |
| Declaration removed | The schedule stays and **keeps firing**; a warning names it on every start. Delete it if you no longer need it. Declaring the same thing again picks it up. |

During a rolling deployment, a restarted scheduler with the old code puts the
old values back. The scheduler that started last wins.

### Copies left by earlier versions

Earlier versions added another copy of every declaration on each start, and all
copies fire. They look exactly like schedules created with
`schedule_interval()` or `schedule_cron()`, so taskflow never deletes them:

- If one stored schedule equals the declaration, it is adopted, with its pause,
  run count and next fire.
- If there are several, or the only one with the same trigger differs in
  another setting, the declaration is **not applied**. Nothing is added, the
  stored schedules go on as before, and a warning lists their ids.
- 0.3.0 stored a composite trigger's `ZoneInfo` members as UTC. Such a schedule is
  recognised too: it gets the declared timezone and keeps its id, pause and run
  count. If another declaration of the task would have been stored alike, for
  example the same times in two timezones, nothing is changed; a warning asks you to
  delete these schedules, and the next start creates one for each declaration.

To upgrade: stop all schedulers running the old version, back up the store, and
start the new version **without changing the declarations in the same release**
(changed ones cannot be matched, so a new schedule would be added). For each
warning, keep one schedule, preferably the one with the state you want, and
delete the others:

```bash
taskflow schedule list --json
taskflow schedule delete <schedule-id> --yes
```

The console and `scheduler.delete_schedule(id)` do the same, also for Redis and
PostgreSQL. Then restart one scheduler: it adopts the schedule that is left and
the warning is gone.

## Advanced triggers and policies

### Jitter and aligned intervals

```python
# Thundering-herd protection: each fire shifts forward by up to 30s.
await scheduler.schedule_interval(build_report, every=300, jitter=30.0)

# Aligned grid: fires at :00/:05/:10 ... regardless of creation time.
await scheduler.schedule_interval(build_report, every=300, align_to=300)
```

Jitter is bounded by `every` (fires never cross grid slots); alignment snaps
the fixed-rate grid to wall-clock multiples. `@schedule(every=...)` takes both
arguments too.

A run is late, and subject to the misfire policy, only when it is late for its
shifted time: jitter longer than `misfire_grace_seconds` drops nothing.

### Composite triggers (PRD 4.4)

```python
from taskflow import CompositeTrigger
from taskflow.scheduler.cron import CronTrigger

combo = CompositeTrigger(
    operator="or",
    triggers=[CronTrigger("0 9 * * 1-5"), CronTrigger("0 12 * * 6")],
)

@schedule(composite=combo)
@task(name="market.digest")
async def market_digest(): ...

scheduler.register(market_digest)   # before scheduler.start()
```

Semantics: **OR** fires at the earliest member fire; **AND** fires only where
every member fires simultaneously (jittered members are rejected); an
optional `exclude=[...]` skips instants matched by the listed triggers.

When a member has no more fires (for example a calendar rule whose dates have
passed), an **AND** ends and its schedule is marked `completed`. An **OR**
continues with its remaining members. Composites can be nested, also inside
`exclude`; a nested composite's own exclusions apply.

Members keep their own timezone, given as a name or a `ZoneInfo`. A `tzinfo`
without a name, such as a fixed offset, cannot be stored and raises `ValueError`.

A search stops after 10,000 excluded fires in a row. Five-field cron members can
be excluded for much longer by an expression that covers every minute, such as
`* * 20-31 12 *`: whole hours or days are skipped at once. If the search does stop,
creating the schedule raises `ValueError`. A running schedule still makes its due
run, is then `paused`, and an error is logged; change its trigger, or resume it
near the end of the excluded time. The same applies to any trigger that raises
while its next run is computed.

### Event-driven schedules

```python
@schedule(on_event="customer.created", overlap_policy="forbid")
@task(name="customers.provision")
async def provision(): ...

scheduler.register(provision)   # before scheduler.start()
```

See [events.md](events.md) — event schedules are never time-claimed.

### Overlap policies (PRD 4.6)

| Policy | Behavior while a previous fire is active |
|---|---|
| `allow` (default) | dispatch anyway |
| `forbid` | skip the occurrence, advance normally |
| `queue` | defer: the fire stays due and retries each tick until free |
| `coalesce` | merge the pending occurrence into the active execution |
| `replace` | cancel the active invocation(s), then dispatch |

```python
await scheduler.schedule_cron(build_report, cron="*/5 * * * *", overlap_policy="forbid")
```

Enforcement reads active executions through the persisted `schedule_id`
linkage, so it holds across multiple schedulers. `replace` is the exception: a
fire that is already running can only be asked to stop by the process that runs
it. If a separate worker process runs it, it runs on beside the new one. Use
`queue` or `forbid` if two must never run at once.
For event-driven schedules see
[events.md](events.md#event-triggered-schedules): they do not support `queue`.

### Schedule lifecycle and preview (PRD 4.7/4.9)

```python
weekly = await scheduler.schedule_cron(build_report, cron="0 9 * * mon")
sid = weekly.id

await scheduler.disable_schedule(sid)     # persists, never fires
await scheduler.enable_schedule(sid)
cloned = await scheduler.clone_schedule(sid)
await scheduler.expire_schedule(sid)
next_run = await scheduler.recalculate_schedule(sid)

times = await scheduler.preview_schedule(sid, occurrences=10)   # no dispatch
times = await scheduler.preview_trigger({"type": "cron", "expression": "0 9 * * *"})
```

`recalculate_schedule` replaces the stored next run with the first one after now,
or after a `start_at` that is still ahead.

CLI: `taskflow schedule preview|clone|disable|enable|recalc`.

### Revisions (SCH-005)

Every mutation bumps the schedule's `revision`. The engine validates the
revision it claimed before releasing; if the schedule changed in between
(paused, updated), the stale advancement is discarded and the change wins.
The contract suite covers the race explicitly.

### Engine tuning and introspection

Three `SchedulerConfig` fields (also `TASKFLOW_*` environment variables or
TOML keys) tune the engine loop:

| Field | Default | Meaning |
|---|---|---|
| `tick_interval` | `1.0` | Seconds to wait between ticks (also the sleep when idle). |
| `dispatch_batch_size` | `100` | Maximum due schedules claimed and processed per tick. |
| `due_index_refresh_interval` | `5.0` | Seconds between authoritative due-scan claims even while the due-index heap says nothing is due (bounds staleness from other processes). |

All are validated eagerly: a non-positive value raises
`ConfigurationError` at `Scheduler(...)` construction, never at first use.

```python
stats = await scheduler.get_engine_stats()   # None when the engine is disabled
# {"ticks": 42, "due_schedules": 7, "fires_dispatched": 7, "late_fires": 2,
#  "skipped_by_reason": {"misfire:fire_once": 1}, "tick_timing_ms": {...}, ...}
report = await scheduler.health()             # includes report["engine"]
```

The engine also emits exactly one structured log line per tick with its
duration and dispatch outcome (idle ticks at `DEBUG`, active ticks at `INFO`).
The web console exposes the same data at `GET /api/scheduler` and a per-
schedule preview at `GET /api/scheduler/next-runs` (see
[web-console.md](../web-console.md)).
