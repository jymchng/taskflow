# Web console QA

Record of the integration and design QA pass on the taskflow console
(`web/`), run against the real `taskflow.webadmin` backend and a scratch SQLite
database. This is a manual record; the automated suite runs in CI.

## Environment

```bash
# backend + built console on one origin (from the repository root)
cd web && npm install && npm run build
TASKFLOW_WEBADMIN_DATA_DIR=/tmp/tf-qa-data \
TASKFLOW_WEBADMIN_WEB_DIST="$PWD/dist" \
python -m taskflow.webadmin
# http://127.0.0.1:8000  (SPA + /api)
```

The backend was started from `src/` with a throwaway data directory, the
console was the production build, and the browser was Chromium driven by
Puppeteer at 390 px / 1440 px, light and dark. `npm run build` (which includes
`tsc --noEmit`) is green. `npm test` was **not** run locally by policy; GitHub
Actions is the test gate.

## Screenshots

At 390 px (phone) and 1440 px (desktop); dark mode is the theme toggle.

| View | 390 px | 1440 px |
| --- | --- | --- |
| Dashboard | ![dashboard at 390](screenshots/dashboard-390.png) | ![dashboard at 1440](screenshots/dashboard-1440.png) |
| Schedules | ![schedules at 390](screenshots/schedules-390.png) | ![schedules at 1440](screenshots/schedules-1440.png) |
| Schedule detail | ![schedule detail at 390](screenshots/schedule-detail-390.png) | ![schedule detail at 1440](screenshots/schedule-detail-1440.png) |
| Runs | ![runs at 390](screenshots/runs-390.png) | ![runs at 1440](screenshots/runs-1440.png) |

Dark mode at 1440: ![runs in dark mode](screenshots/runs-dark-1440.png)

## Manual checklist

Walk the console with the backend running. Every "works" item below was checked
in the browser during this pass.

### Dashboard (`/`)

- [x] Health strip shows scheduler state, version, database and "checked …".
- [x] Counters match `/api/stats` (schedules active/paused, runs by state).
- [x] Next up lists upcoming fires and links each to its schedule.
- [x] Recent activity lists the latest runs and links to run detail.
- [x] Backend panel links to Settings; Refresh re-fetches every query.
- [x] With the API unreachable, every panel shows its own error with Retry.

### Schedules (`/schedules`)

- [x] Rows show task, trigger, next fire, state, last run and row actions.
- [x] Search matches task, id, queue, description and trigger text.
- [x] State and task filters combine; Clear resets them; count stays honest.
- [x] Pagination disables Previous/Next at the edges.
- [x] Empty list shows "No schedules yet" with a create action.
- [x] Filtering everything out shows "No schedules match" + Clear filters.
- [x] Pause/resume from a row updates the badge and toasts (no crash when the
      list cache is already loaded).
- [x] Run now toasts the dispatched run.
- [x] Delete asks for confirmation, removes the schedule and keeps its runs.
- [x] With the API unreachable, the page shows the error state with Retry.

### Create (`/schedules/new`)

- [x] Registered tasks come from `/api/tasks`.
- [x] Submitting empty highlights the task picker and moves focus there.
- [x] Invalid cron and invalid args JSON show inline errors tied to the fields,
      and focus moves to the first invalid control.
- [x] Interval / once builders validate and preview; a past one-off warns.
- [x] Creating navigates to the detail page and the schedule is listed.
- [x] A dirty form prompts before leaving (link guard + `beforeunload`).

### Schedule detail (`/schedules/:id`)

- [x] Header shows task, state, queue, next fire and recorded runs.
- [x] Pause/resume flips the badge immediately and toasts.
- [x] Run now dispatches and the recent runs table shows the new run.
- [x] All runs / Runs for this schedule deep-link to
      `/runs?schedule_id=<id>` (filter chip shows the schedule name).
- [x] Edit trigger/queue/description, Save updates the summary and toasts.
- [x] Upcoming shows the server-reported next fire (or an honest empty state).
- [x] Unknown id shows the not-found state, not a crash.

### Runs (`/runs`, `/runs/:id`)

- [x] History is newest first with run, schedule link, status, started and
      duration; active runs poll every 5 s and pause when the tab is hidden.
- [x] Status filter goes to the API; text search filters the loaded window;
      filters live in the URL and survive reload/back.
- [x] Pagination footer states how many runs were loaded.
- [x] Empty and filtered-empty states differ and offer the right action.
- [x] Run detail shows status, ids with copy, task, queue, attempts, timing,
      duration, error/traceback and the related schedule card.
- [x] Unknown run id shows the not-found state.

### Settings (`/settings`)

- [x] Connection card reads `/api/health`; Re-check and Raw health work.
- [x] Light / Dark / System radio cards apply immediately and persist.
- [x] Theme toggle in the topbar matches the resolved theme.
- [x] Data and documentation links point at real destinations.

### Quality

- [x] 390 px and 320 px: no horizontal document overflow; tables scroll
      inside their card; forms stack; actions wrap.
- [x] Light and dark: surfaces, borders, badges, JSON editors and tables stay
      readable.
- [x] Keyboard: skip link, sidebar, filters, row actions, radios and dialogs are
      reachable; Escape closes the mobile drawer and the dialog; focus returns
      to the trigger.
- [x] Command palette (Ctrl/Cmd+K): filter, arrow keys, Enter navigates.
- [x] `axe-core` reports no violations on every route (after the fixes below).
- [x] Toast region is announced (`role="status"` / `role="alert"` per toast).

### Remote submission (CLI/client, no console page)

- [x] `taskflow remote submit ping --url http://127.0.0.1:8000 --delay 120`
      returns a queued submission.
- [x] `taskflow remote cancel <id> --url http://127.0.0.1:8000` returns
      `status: "cancelled"` and exits 0.
- [x] `taskflow remote status <id>` and the runs list reflect the final state.

## Findings fixed in this pass

| # | Symptom | Cause | Fix |
| --- | --- | --- | --- |
| 1 | "Run now" toasted `Couldn't start a run - n is not iterable` | The run page cache is a `RunPage` envelope, but the mutation spread it as an array | `prependRunToPage` updates `data` and `meta.total` |
| 2 | Pause/resume/delete/edit threw `n.map is not a function` when the schedules list had loaded | List cache is a `SchedulePage`, mutations treated it as `Schedule[]` | `updateScheduleInPage` / `removeScheduleFromPage` keep the envelope |
| 3 | More than 50 schedules were silently invisible | `useSchedules` used the API default page size | Request `limit: 500` (the backend maximum) |
| 4 | Filter select chevrons sat at the far right of the page | Width class landed on the `<select>`, not its wrapper | Wrap each select in a sized div |
| 5 | `/runs` overflowed horizontally at 320 px | Absolutely positioned screen-reader text escaped the table's scroll container | Table scroll wrapper is `relative` |
| 6 | Heading order `h1 -> h3` on dashboard/settings/run detail | `CardTitle` defaulted to `h3`; counters used `h4` under an `h2` | Cards default to `h2`, counter blocks to `h3` |
| 7 | `aria-label` on a role-less toast container (axe serious) | Container had no landmark role and rendered when empty | Labelled `region`, rendered only while toasts exist |
| 8 | Command trigger had no accessible name at 390 px | Its text is `hidden` on mobile and the button only had a `title` | Added `aria-label="Open command palette"` |
| 9 | Closing the mobile drawer dropped focus to the body | No focus restore in the drawer effect | Restore focus to the element that opened it |

Regression coverage for 1 and 2 lives in
`src/features/schedules/cache.test.ts`.

## Remaining gaps (outside this slice)

- `GET /api/schedules` reports `stats.run_count` / `last_fire_at` from the
  persisted schedule record; `run-now` dispatches do not update it, so the
  detail header can say "0 runs recorded" next to a populated recent-runs table.
  This is backend behaviour, shown honestly by the console.
- There is no console page for remote submissions or authentication; the
  submission API is exercised with the CLI/client (see
  `docs/remote-submission.md`).
- Run history pages client-side over the newest 100 runs; older runs need the
  API's `offset` (not yet wired to the UI).
- Breadcrumbs for detail routes read "Schedule detail" / "Run detail" until the
  resource name is available.
- Lighthouse timing thresholds can flake on a loaded machine; CI uses the
  defaults.
