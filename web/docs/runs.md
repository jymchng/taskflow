# Runs

The run history and run detail pages of the console. A **run** is one task
invocation recorded by the scheduler; the API under `/api/runs` returns them
newest first.

| Route | Feature | Purpose |
| --- | --- | --- |
| `/runs` | `RunsHistory` | Filterable, paginated history with live polling |
| `/runs/:id` | `RunDetail` | Metadata, timing, error/traceback, attempts and the related schedule |

Code lives in `src/features/runs/`; `src/pages/RunsPage.tsx` and
`src/pages/RunDetailPage.tsx` are thin route wrappers.

## Data flow

```
/runs            GET /api/runs?schedule_id=&status=&limit=100
/runs?schedule_id  + GET /api/schedules/{id}   (filter chip name)
/runs/:id        GET /api/runs/{id}
/runs/:id        + GET /api/schedules/{schedule_id} when the run has one
```

- `schedule_id`, `status` and `q` are kept in the URL, so a filtered view is
  shareable and the back button works. Unknown status values are ignored
  instead of being sent to the API (which answers `422 invalid_status`).
- Text search (`q`) is client-side: the API has no text parameter. It matches
  task, run id, schedule id and status over the loaded window.
- The API has no offset parameter, so pagination is over the newest 100 runs
  (`RUNS_FETCH_LIMIT`). The footer says how many were loaded; filters narrow
  the window when older runs are needed.
- While any loaded run is active (`queued`, `claimed`, `running`, `retrying`)
  TanStack Query refetches every 5 s. Polling stops when the runs settle and
  pauses while the tab is hidden (`document.visibilityState`). The header shows
  **Live** while polling and **Paused** when the tab is hidden.
- Errors use the shared envelope `{"error": {"code", "message", "hint"?}}` and
  render through `ErrorState` with a retry.

### Contract notes

The admin API's schedule payload returns `task_name` and `next_fire_at`; the
console's `Schedule` type also knows `name` and `next_run_at`. The runs feature
reads whichever exists (`scheduleTitle`, `scheduleNextRunAt` in
`src/features/runs/lib/schedule.ts`) rather than assuming one shape.

## Deep links

Schedule pages should link to a schedule's run history with the helper:

```tsx
import { runsHref } from "@/features/runs";

<Link to={runsHref({ scheduleId: schedule.id })}>View runs</Link>
```

which produces `/runs?schedule_id=<encoded id>`. The run detail links back to
`/schedules/<id>` and to `/runs?schedule_id=<id>`.

## Manual checklist

Requires the admin API on `:8000` (with at least one schedule and some runs)
and `npm run dev` in `web/`.

### List

- [ ] `/runs` shows the newest runs first with schedule, status, relative
      start time and duration; each row opens its run.
- [ ] The id under each task name is the run id; the schedule column links to
      the schedule and shows "Manual" for runs without one.
- [ ] Long task names and ids truncate instead of pushing the table sideways.
- [ ] Relative times and elapsed durations refresh while the page stays open.
- [ ] Status select filters through the API (`?status=` in the URL); the
      selected value survives a reload.
- [ ] Typing in search filters the loaded rows by task, run id, schedule id or
      status; it updates `?q=` and does not hit the API.
- [ ] `?schedule_id=<id>` shows the schedule chip with the schedule's name
      (fetched from `/api/schedules/{id}`), a clear button, and only that
      schedule's runs. The chip's `X` removes the parameter.
- [ ] Clearing filters resets the URL and the table.
- [ ] Pagination shows the correct range and total; Previous/Next move pages
      and disable at the ends. With one page no pager is shown.
- [ ] While a run is queued/running the header shows **Live** and the view
      updates every ~5 s; the indicator disappears once every run settles.
- [ ] Switching to another tab shows **Paused** and stops requests; returning
      resumes.
- [ ] With no runs at all: the "No runs yet" empty state links to schedules.
- [ ] With filters that match nothing: the "No runs match these filters"
      empty state offers Clear filters.
- [ ] Stopping the backend and refreshing shows the error state with a Retry
      button; Retry recovers once the backend is back.
- [ ] The table header and every control are reachable with Tab and visible
      focus rings; the status filter is usable with the keyboard alone.

### Detail

- [ ] `/runs/<id>` shows the task as the title, the status badge and the full
      run id with a copy action.
- [ ] Metadata shows task, queue, attempts (with "retried" when > 1), started,
      finished and duration; absolute and relative times agree.
- [ ] A running run shows "In progress" for the finish time, an elapsed "so
      far" duration, **Live** polling and no error card.
- [ ] A failed run with a traceback renders it verbatim in a scrollable,
      focusable monospace block; the copy button copies the whole text.
- [ ] A run whose stored arguments the console can't read shows a notice with
      the reason and what to do; other runs show nothing extra.
- [ ] A plain error message wraps instead of being cut off.
- [ ] The schedule card shows the schedule name, status, trigger and next run,
      with Open schedule and All runs for this schedule links.
- [ ] A run without a schedule explains that it was dispatched directly.
- [ ] A deleted schedule still renders the card with the id and links, not an
      endless spinner.
- [ ] `/runs/missing` shows "Run not found" with the API hint and a back link,
      and no retry button.
- [ ] Copying an id shows a success toast; a browser that blocks the clipboard
      shows an error toast instead (try a non-HTTPS origin).

### Narrow screen and themes

- [ ] At 390 px the table fits (or scrolls deliberately), the filter bar
      stacks, the page actions wrap and the pagination stays usable.
- [ ] Detail cards stack in one column; the traceback scrolls horizontally
      rather than breaking paths mid-word.
- [ ] Light, dark and system themes all keep text, badges, hairlines and the
      traceback readable; toggle with the topbar control.
- [ ] With `prefers-reduced-motion` enabled the live dot does not animate.

## Known gaps

- No retry or cancel actions: the API exposes no endpoint for them, so the
  detail page reports attempts instead of offering an action it cannot keep.
- Logs are not shown as a separate stream: `/api/runs/{id}` returns the last
  error (with traceback when taskflow attaches one), not captured stdout.
- Pagination is a window over the newest 100 runs because `GET /api/runs` has
  no offset/cursor.
