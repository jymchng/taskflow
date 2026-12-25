# Guides: scheduling

## One-shot

```python
from datetime import datetime, timedelta

handle = await scheduler.schedule_once(report_task, run_at=datetime(...), report_id=1)
handle = await scheduler.enqueue_at(report_task, at=datetime(...), report_id=2)
handle = await scheduler.enqueue_at(report_task, datetime=datetime(...), report_id=3)
```

`schedule_once`/`enqueue_at` create the invocation record immediately (status
`scheduled`) and a persisted one-shot schedule that dispatches it at `run_at`
— durable across restarts, with misfire policy applied if the time passes
while the scheduler is down.

## Intervals: fixed-rate vs fixed-delay

```python
await scheduler.schedule_interval(poll, every=60.0, fixed_rate=True)   # grid anchored at start
await scheduler.schedule_interval(poll, every=60.0, fixed_rate=False)  # measured from last fire
await scheduler.schedule_interval(poll, every=60.0, max_runs=10,
                                  start_at=datetime(...), end_at=datetime(...))
```

- **fixed_rate**: fires land on `anchor + n*every` (anchor = `start_at` or
  creation time). Late engines do not shift the grid; missed ticks are
  misfires.
- **fixed_delay**: next fire = previous fire + interval; slow runs push
  subsequent fires later, never accumulating backlog.

## Cron

```python
await scheduler.schedule_cron(nightly, cron="0 3 * * *", timezone="Asia/Singapore")
await scheduler.schedule_cron(cleanup, cron="0 */6 * * *")
```

Five-field expressions with ranges, steps, lists, month/weekday names, the
cron dom/dow OR rule, and timezone-aware evaluation (DST: nonexistent local
times resolve with fold=0 semantics — documented in
`scheduler/cron.py`). Six-field/extended syntax delegates to croniter when
`taskflow[cron]` is installed.

## Calendar rules

```python
from datetime import time
from taskflow.scheduler.calendar import CalendarRule

await scheduler.schedule_calendar(standup, rule=CalendarRule.on_weekdays(
    ["mon", "tue", "wed", "thu", "fri"], [time(9, 0)]))
await scheduler.schedule_calendar(invoice, rule=CalendarRule.monthly(1, [time(6, 0)]))
await scheduler.schedule_calendar(report, rule=CalendarRule.nth_weekday_of_month(-1, "fri", [time(17, 0)]))
await scheduler.schedule_calendar(export, rule=CalendarRule.on_dates([date(2026, 12, 31)], [time(23, 0)]))
```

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
| `fire_all` | run every missed fire, capped by `misfire_catchup_limit` (latest kept) |

A fire within `misfire_grace_seconds` of its scheduled time is normal
operation, not a misfire. The policy also covers a schedule's very first fire:
if the engine reaches it late (for example after a restart), it is resolved
like any other. A one-shot dropped by `skip` has its invocation `cancelled`.
A one-shot invocation that was already started or cancelled is not dispatched
again. Configure globally
(`SchedulerConfig.misfire_*`) or per schedule (`misfire_policy=`).

## Managing schedules

```python
schedule = await scheduler.schedule_interval(job, every=60.0)
await schedule.pause()          # scheduler.pause_schedule(id)
await schedule.resume()         # next run recomputed from now
await schedule.cancel()         # status completed; no further fires
await schedule.delete()
await schedule.reschedule(cron="0 5 * * *", timezone="UTC")
record = await scheduler.get_schedule_record(schedule.id)   # raw record
page = await scheduler.list_schedules(status="active")
```

Persisted schedules survive restarts (durable backends): on startup the engine
re-claims due schedules and applies misfire policies to the paused window.

## Declaring schedules in code

```python
@schedule(cron="0 3 * * *", key="nightly")
@schedule(every=3600.0)
@task(name="reports.build")
async def build(): ...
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
| Declaration changed | Only the changed fields are updated. The next fire is recomputed only if the trigger, timezone or `start_at` changed. A paused, disabled or cancelled schedule stays so; one that ended by itself (`max_runs`, `end_at`, one-shot fired) resumes if the change allows more runs. |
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

To upgrade: stop all schedulers running the old version, back up the store, and
start the new version **without changing the declarations in the same release**
(changed ones cannot be matched, so a new schedule would be added). For each
warning, keep one schedule, preferably the one with the state you want, and
delete the others:

```bash
taskflow schedule list --json
taskflow schedule delete <schedule-id>
```

The console and `scheduler.delete_schedule(id)` do the same, also for Redis and
PostgreSQL. Then restart one scheduler: it adopts the schedule that is left and
the warning is gone.

## Advanced triggers and policies

### Jitter and aligned intervals

```python
# Thundering-herd protection: each fire shifts forward by up to 30s.
await scheduler.schedule_interval(task, every=300, jitter=30.0)

# Aligned grid: fires at :00/:05/:10 ... regardless of creation time.
await scheduler.schedule_interval(task, every=300, align_to=300)
```

Jitter is bounded by `every` (fires never cross grid slots); alignment snaps
the fixed-rate grid to wall-clock multiples.

### Composite triggers (PRD 4.4)

```python
from taskflow import CompositeTrigger, schedule

combo = CompositeTrigger(
    operator="or",
    triggers=[CronTrigger("0 9 * * 1-5"), CronTrigger("0 12 * * 6")],
)

@schedule(composite=combo)
async def market_digest(): ...
```

Semantics: **OR** fires at the earliest member fire; **AND** fires only where
every member fires simultaneously (jittered members are rejected); an
optional `exclude=[...]` skips instants matched by the listed triggers.

### Event-driven schedules

```python
@schedule(on_event="customer.created", overlap_policy="forbid")
async def provision(): ...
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
await scheduler.schedule_cron(task, cron="*/5 * * * *", overlap_policy="forbid")
```

Enforcement reads active executions through the persisted `schedule_id`
linkage, so it holds across multiple schedulers.

### Schedule lifecycle and preview (PRD 4.7/4.9)

```python
await scheduler.disable_schedule(sid)     # persists, never fires
await scheduler.enable_schedule(sid)
cloned = await scheduler.clone_schedule(sid)
await scheduler.expire_schedule(sid)
next_run = await scheduler.recalculate_schedule(sid)

times = await scheduler.preview_schedule(sid, occurrences=10)   # no dispatch
times = await scheduler.preview_trigger({"type": "cron", "expression": "0 9 * * *"})
```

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
