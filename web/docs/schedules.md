# Schedules feature

The schedules slice of the taskflow console: list, create, inspect and edit
schedules, plus the lifecycle actions the admin API exposes.

## Routes

| Path | Component |
| --- | --- |
| `/schedules` | `SchedulesListPage` - filters, pagination, row actions |
| `/schedules/new` | `ScheduleCreatePage` - task picker, trigger builder, payload |
| `/schedules/:id` | `ScheduleDetailPage` - facts, trigger editor, upcoming and recent runs |

`src/pages/SchedulesPage.tsx`, `ScheduleNewPage.tsx` and
`ScheduleDetailPage.tsx` are thin re-exports, so `App.tsx` keeps its route
table.

## Files

```
web/src/features/schedules/
  trigger.ts               cron parser/validator, timezone validation,
                           presets, draft <-> Trigger conversion, summaries
  TriggerEditor.tsx        cron / interval / once builder (remembers drafts)
  json.ts                  args/kwargs parsing and shape validation
  JsonField.tsx            monospace JSON editor with inline errors
  useDirtyGuard.ts         unsaved-changes guard: unload, links, command palette
  useScheduleMutations.ts  optimistic pause/resume, run-now, delete
  ScheduleActions.tsx      lifecycle buttons + delete confirmation dialog
  ScheduleStateBadge.tsx   schedule and run status badges
  Fact.tsx                 label/value row for detail summaries
  ScheduleCreatePage.tsx   /schedules/new
  ScheduleDetailPage.tsx   /schedules/:id
  ScheduleRunsCard.tsx     recent runs, linked to /runs?schedule_id=...
  ScheduleSettingsForm.tsx inline trigger/queue/description editor
  ScheduleUpcomingCard.tsx server-reported upcoming fires
  SchedulesListPage.tsx    /schedules
```

## API contract used

- `GET/POST /api/schedules`, `GET/PATCH/DELETE /api/schedules/{id}`
- `POST /api/schedules/{id}/pause|resume|run-now`
- `GET /api/tasks`, `GET /api/runs?schedule_id=&limit=`, `GET /api/stats`
- Trigger shapes: `{kind:"cron", expr, timezone}`,
  `{kind:"interval", seconds, fixed_rate?}`, `{kind:"once", run_at}`. The API
  reads a missing `fixed_rate` as `true`, so an edit sends back the schedule's
  own value.
- Errors: `{"error": {"code", "message", "hint"?}}` (normalized by
  `lib/api.ts`).

Response field names follow the FastAPI admin service
(`docs/web-console.md`): schedules expose `task_name`, `enabled`,
`next_fire_at`, `queue`, `description` and `stats`; runs expose `task_name`,
`error`, `queue` and `attempts`.

## Running it

```bash
# backend (repo root)
python -m taskflow.webadmin          # http://127.0.0.1:8000

# frontend
cd web
npm install
npm run dev                         # http://localhost:5173, /api proxied to :8000
```

The console has no auth UI and expects the admin API on the same origin (or
`VITE_API_BASE_URL`).

## Manual checklist

Run the backend and frontend, then walk through:

**List**
- [ ] `/schedules` loads rows with task name, trigger summary, next fire,
      state and last run status.
- [ ] Search filters by task, id, queue, description and trigger text.
- [ ] Enabled / paused filters and the task filter combine correctly.
- [ ] Pagination appears past 10 rows; Previous/Next disable at the edges.
- [ ] Empty list shows the "No schedules yet" state with a create action.
- [ ] Filtering everything out shows "No schedules match" + Clear filters.
- [ ] Backend stopped: the page shows the error state with Retry.

**Create**
- [ ] `/schedules/new` lists registered tasks from `/api/tasks`.
- [ ] Submitting with no task highlights the task picker.
- [ ] Cron: presets fill the expression; invalid expressions (wrong field
      count, bad ranges, bad steps) show an inline error.
- [ ] Cron: an invalid timezone shows an inline error; a valid one is accepted.
- [ ] Interval: amount + unit previews the humanized duration; zero/negative
      is rejected.
- [ ] Once: an empty or invalid datetime is rejected; a past time warns.
- [ ] Args must be a JSON array; kwargs must be a JSON object; bad JSON shows
      the parser message and Format leaves invalid text unchanged.
- [ ] Queue and description are optional; creating navigates to the detail
      page and the new schedule is visible.
- [ ] Editing any field then clicking a sidebar link prompts before leaving;
      Cancel also prompts; reloading prompts through `beforeunload`.

**Detail**
- [ ] Header shows the task name, state, queue and next fire.
- [ ] Pause/resume flips the badge immediately, toasts, and rolls back if the
      request fails.
- [ ] Run now toasts the queued run and the recent runs table refreshes.
- [ ] Run now on the list updates that row's Last run from the API, and it
      follows the run (every 5 s while a scheduled run is active) until it ends.
- [ ] Delete asks for confirmation, removes the schedule, returns to the list.
- [ ] Edit trigger/queue/description, Save updates the summary and toasts;
      Cancel with changes asks first.
- [ ] Upcoming shows the server-reported next fire (or an honest empty state
      when paused).
- [ ] Recent runs show status, started, duration, attempts and errors, and the
      "All runs" link points at `/runs?schedule_id=<id>`.
- [ ] A schedule whose stored arguments the console can't read shows a notice
      with the reason and a link to create a replacement.
- [ ] Unknown schedule id shows the not-found state, not a crash.

**Quality**
- [ ] 390px wide: table collapses to task + actions, forms stack, buttons wrap.
- [ ] Dark mode: all surfaces, borders, badges and JSON editors stay readable.
- [ ] Keyboard: tab reaches filters, rows, actions, radios and dialogs; Escape
      closes the delete dialog; focus returns after it closes.
- [ ] Screen reader: inputs have labels, errors are tied with
      `aria-describedby`, status changes are announced by toasts.

## Testing

There is no local test runner for this slice. `npm run typecheck` and
`npm run build` are the local sanity checks; the authoritative gate is the
`web` job in `.github/workflows/ci.yml` (Node 22, `npm ci`, `npm run build`).

## Known gaps

- The trigger builder shows no control for an interval's `fixed_rate`: new
  schedules use the API default (fixed rate) and edits keep the current mode.
- `PATCH /api/schedules/{id}` accepts trigger, queue, description and enabled
  only - task, args and kwargs are fixed at creation. The detail editor does
  not offer them.
- The dirty guard asks before links, the command palette, Back, Forward and page
  unloads. A declined Back or Forward is undone with the opposite step, so the
  address bar shows the other page while the prompt is open. It relies on the
  entry numbers React Router keeps in `history.state`: an entry without one,
  such as a `#fragment` typed into the address bar, is not guarded.
  jsdom runs `window` listeners in another order than Chromium, so check changes
  to `src/lib/navigation-guard.ts` in a real browser too.
- Upcoming runs are whatever `/api/stats` reports for the schedule plus the
  schedule's `next_fire_at`; the console does not project future cron fires.
- `run-now` has no schedule state to optimistically update; it toasts the
  returned run and prepends it to the schedule's run cache before refetching.
- Schedules created outside the console with non-cron/interval/once triggers
  are listed and shown read-only; their queue/description stay editable.
