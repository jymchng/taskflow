# Submissions

The remote submission slice of the console: submit a registered task over the
webadmin API, then watch, inspect and cancel the invocations it created.

A **submission** is a task invocation accepted over HTTP. Its `id` is the
submission id and currently equals `invocation_id`; the API returns both so
clients can use the submission vocabulary while taskflow's own inspection
commands keep working. See [`docs/remote-submission.md`](../../docs/remote-submission.md)
for the backend contract.

## Routes

| Path | Component | Purpose |
| --- | --- | --- |
| `/submissions` | `SubmissionsPage` | Submit form, filters, recent submissions table, detail and cancel dialogs |

`src/pages/SubmissionsPage.tsx` is a thin re-export, so `App.tsx` keeps its
route table. The page is also linked from the sidebar and the dashboard.

## Files

```
web/src/features/submissions/
  lib/status.ts                 terminal/active states, duration, status options
  queries.ts                    useSubmissionsQuery, useSubmissionQuery (+ polling)
  useSubmissionFilters.ts       URL state for status, task, limit and offset
  useSubmissionMutations.ts     submit + optimistic cancel with rollback
  SubmissionStatusBadge.tsx     status pill
  SubmissionForm.tsx            task picker, args/kwargs, delivery options
  SubmissionsFilters.tsx        status / task controls
  SubmissionsPagination.tsx     previous/next + page size (offset pager)
  SubmissionsTable.tsx          recent submissions with row actions
  SubmissionDetailDialog.tsx    GET /api/submissions/{id} in a dialog
  CancelSubmissionDialog.tsx    confirmation before DELETE
  SubmissionsPage.tsx           /submissions
  test-utils.tsx                provider wrapper and fetch stub (tests only)
```

## API contract used

- `POST /api/submissions` - `{task_name, args, kwargs, queue, priority, delay, idempotency_key}`
  (`201`, or `200` on an idempotent replay)
- `GET /api/submissions?status=&task=&limit=&offset=` - recent submissions,
  newest first (a bare array, not a paginated envelope)
- `GET /api/submissions/{id}` - status, result/error and timestamps
- `DELETE /api/submissions/{id}` - cancel; `409 not_cancellable` once terminal, or while it runs in another process
- `GET /api/tasks` - the task picker
- Errors use `{"error": {"code", "message", "hint"?}}`, normalized by
  `lib/api.ts`.

The list is offset-paginated: Previous/Next move by the page size and the page
size control offers 25–500. `limit` and `offset` live in the URL next to the
status/task filters, and changing a filter or the page size returns to the
first page. The API returns no total, so Next is enabled while a page is full.
While a visible submission is active
(pending/scheduled/queued/claimed/running/retrying) TanStack Query refetches
every 5 s; polling stops once everything is terminal and pauses on a hidden tab.

## API token

`TASKFLOW_WEBADMIN_API_TOKEN` guards the submission endpoints and every change
to schedules; other reads stay open. Settings → API
access has a token field: it is stored in `sessionStorage` for the current tab
by default, and the "Remember on this device" checkbox opts into
`localStorage` (with a warning, since any user of that browser could then read
it). The client sends `Authorization: Bearer <token>` on every request and
never logs the value. A 401 (or a 403 `invalid_token`) shows a reconnect banner
with a link back to Settings until the API accepts the token: a change or a
submissions request succeeds. The refused form links there as well and gets its
input back afterwards (`lib/kept-draft.ts`).
Settings checks a saved token against the submission API. Use Clear
token to forget it.

## Types

`web/openapi.json` now includes the submission endpoints.
`web/src/types/api.ts` derives `Submission`, `SubmissionCreate` and
`SubmissionFilters` from the generated `src/api/schema.d.ts`, so a backend
contract change is a TypeScript error. Regenerate after an API change:

```bash
python scripts/export_openapi.py   # repo root -> web/openapi.json
cd web && npm run generate:api     # -> src/api/schema.d.ts
```

The args/kwargs editor and JSON parser are shared with the schedules feature
(`features/schedules/JsonField.tsx`, `json.ts`).

## Running it

```bash
# backend (repo root)
python -m taskflow.webadmin          # http://127.0.0.1:8000

# frontend
cd web
npm install
npm run dev                         # http://localhost:5173, /api proxied to :8000
```

Set `TASKFLOW_WEBADMIN_API_TOKEN` on the backend to require a token, then paste
it into Settings → API access in the console.

## Manual checklist

Requires the admin API on `:8000` and `npm run dev` in `web/`.

### Submit form

- [ ] The task picker lists `GET /api/tasks`; selecting a task shows its
      description and queue hint.
- [ ] Submitting with no task shows "Choose a task." and focuses the picker.
- [ ] Args must be a JSON array and kwargs a JSON object; invalid JSON shows the
      parser message inline and does not send a request.
- [ ] A fractional priority and a negative delay are rejected inline.
- [ ] Queue, priority, delay and idempotency key are optional and reach the
      request body when filled.
- [ ] Submitting disables the button with a spinner, then shows the created
      submission with its id, a copy action, a success toast and a "View
      details" action.
- [ ] The idempotency key clears after a successful submission.
- [ ] A backend error (unknown task, bad arguments) renders the normalized
      error envelope above the form.

### List

- [ ] `/submissions` shows rows newest first with task, status badge,
      submitted/finished times and duration.
- [ ] The status and task selects update the URL and the API request; reloading
      the URL restores the filters.
- [ ] The limit control changes the fetched window and is reflected in the
      "window of N" caption.
- [ ] Clearing filters resets the URL and the table.
- [ ] Empty (no submissions) and filtered-empty states differ; the filtered one
      offers Clear filters.
- [ ] Backend stopped: the error state shows the message and a working Retry.
- [ ] While a submission is active the header shows the active count and the
      list updates every ~5 s; it settles once everything is terminal.
- [ ] The table scrolls horizontally at 320 px instead of widening the page,
      and every row action is reachable with Tab.

### Detail

- [ ] Opening a row fetches `GET /api/submissions/{id}` and shows status, task,
      queue, priority, attempts, submitted/scheduled/started/finished,
      duration and the full submission and invocation ids.
- [ ] Submission and invocation ids copy with a toast; a blocked clipboard
      shows an error toast instead.
- [ ] A successful submission shows its result as formatted JSON (or plain
      text) with a copy action.
- [ ] A failed submission shows the error text; a traceback stays readable and
      scrollable.
- [ ] A submission whose stored arguments the console can't read shows a notice
      with the reason and what to do.
- [ ] An active submission polls and shows "In progress" for the finish time.
- [ ] A submission cancelled before it started shows "Never started" for the
      finish time, and says why there is no result.
- [ ] `/submissions/missing` (via a stale id) shows "Submission not found"
      without a retry button.
- [ ] Escape closes the dialog and focus returns to the row action.
- [ ] Focus stays on the same control while an active submission polls.

### Cancel

- [ ] Cancel on a queued submission opens the confirmation with task, id and
      status; "Keep it" closes without a request.
- [ ] Confirming flips the row to Cancelled immediately (optimistic), then
      toasts "Submission cancelled". If the API answers that it is still
      `running`, the row shows that and the toast says "Asked to stop".
- [ ] A `409 not_cancellable` rolls the row back to its real status and shows
      "This submission can no longer be cancelled" with the API hint.
- [ ] After confirming, focus is on the same row's Cancel button.
- [ ] The cancel action is disabled for terminal submissions
      (succeeded/failed/cancelled/timed_out).
- [ ] Cancelling from the detail dialog closes the detail and opens the same
      confirmation (only one dialog at a time).

### Themes and accessibility

- [ ] Light, dark and system themes keep text, badges, hairlines and the result
      block readable.
- [ ] Keyboard: the task picker, JSON editors, delivery inputs, filters, table
      actions and dialog buttons are reachable with Tab; focus rings are
      visible; Escape closes dialogs.
- [ ] Form errors are tied to their inputs with `aria-describedby`; toasts are
      announced (polite for success, alert for errors).
- [ ] At 320 px the form stacks, the filters wrap and the table scrolls.

## Testing

Vitest + Testing Library cover the form validation, the list states (empty,
rows, error, filter wiring) and the cancel flow (confirmation, optimistic state,
409 rollback) with a stubbed API:

```bash
npm test        # CI runs this; do not run it on the shared machine
npm run build   # typecheck + production build (local sanity check)
```

`test-utils.tsx` wraps components in `QueryClientProvider`, `ToastProvider` and
`MemoryRouter`, and routes the stubbed `fetch` by method and path.

## Screenshots

`web/docs/screenshots/submissions/` holds `/submissions` at 390 px and 1440 px
in light and dark themes, captured with headless Chromium.

## Known gaps

- The list API returns no total, so the pager cannot show a page count and
  enables Next whenever the current page is full.
- The task filter is a select over registered tasks; a submission for a task
  that was unregistered later is still shown and its name is kept as an option.
- Results are displayed as returned by the API; there is no structured viewer
  for non-JSON-serializable values (the backend only returns JSON values).
