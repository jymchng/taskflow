# taskflow console (`web/`)

The web console for taskflow: a Vite + React 18 + TypeScript + Tailwind app that
talks to the FastAPI admin service under `/api`.

The console covers the whole operator loop: dashboard, schedules (list, create,
detail, edit, pause/resume, run now, delete), runs (history and detail),
submissions (submit, page, inspect, cancel) and settings (including the
webadmin API token), plus a read-only view of workflow executions and their
step graphs. Feature notes live in [`docs/`](docs/) (`schedules.md`, `runs.md`,
`submissions.md`, `workflows.md`) and the manual QA record in
[`docs/qa.md`](docs/qa.md).

## Quick start

Requires Node 22+.

```bash
npm install
npm run dev        # http://localhost:5173, /api proxied to http://localhost:8000
npm run build      # typecheck + production build into dist/
npm run preview    # serve dist/ on :4173
npm run typecheck  # tsc --noEmit only
npm run generate:api  # regenerate src/api/schema.d.ts from openapi.json
```

API types are generated from the backend's OpenAPI document. To refresh them
after an API change: `python scripts/export_openapi.py` from the repository
root (writes `web/openapi.json`), then `npm run generate:api` here. Both
generated files are committed, so a plain web build needs no Python.

The backend is a separate process; start it on port 8000 (or set
`VITE_API_BASE_URL` to another origin) before expecting live data.

## Structure

```
web/
  index.html                 theme bootstrap before first paint
  src/
    main.tsx                 providers: theme, query, toast, router
    App.tsx                  route table
    styles/
      tokens.css             design tokens (light + dark)
      globals.css            Tailwind layers, base styles, skip link
    components/
      ui/                    primitives (Button, Input, Select, Badge, Card,
                             Dialog, Table, Tabs, Toast, Skeleton, EmptyState,
                             Spinner) exported from ui/index.ts
      layout/                AppShell, Sidebar, Topbar, Breadcrumbs,
                             CommandPalette, PageHeader, ThemeToggle
      dashboard/             health strip, counters, upcoming runs,
                             recent activity, backend panel
      common/                ErrorState
      auth/                  API token card, 401 reconnect banner
    features/
      schedules/             list, create, detail, trigger editor, mutations
      runs/                  history table, filters, run detail, polling
      submissions/           submit form, offset pager, detail, cancel
      workflows/             execution list, step graph (layout + SVG edges)
    pages/                   one component per route
    api/
      schema.d.ts            generated from ../openapi.json (do not edit)
    lib/
      api.ts                 typed fetch client + error normalization
      api-token.ts           API token storage + "auth required" signal
      kept-draft.ts          keeps form input while a token is added in Settings
      queries.ts             query keys and read hooks (TanStack Query)
      format.ts              dates, durations, trigger labels
      status.ts              status -> badge tone mapping
      navigation.ts          sidebar + command palette destinations
      query.ts               shared QueryClient
      cn.ts                  clsx + tailwind-merge
    providers/theme.tsx      light/dark/system preference
    types/api.ts             API types re-exported from api/schema.d.ts
  docs/                      feature notes, qa.md and QA screenshots
```

## Design system

- **Tokens** live in `src/styles/tokens.css` as CSS variables: color, type
  scale, spacing, radii, elevation, motion, light and dark palettes. Colors are
  RGB triplets so Tailwind opacity modifiers work.
- **Tailwind** (`tailwind.config.js`) is wired to those variables. Use the
  semantic names - `bg-surface`, `text-muted`, `border-line`, `rounded-lg`,
  `text-2xl` - never raw hex values in components.
- **Dark mode** is class-based (`darkMode: "class"`). `ThemeProvider` toggles
  `html.dark`, persists the choice as `taskflow-theme` in localStorage
  (`light` | `dark` | `system`), and follows the OS setting while on `system`.
  `index.html` applies the stored value before first paint to avoid a flash.
- **Type** is IBM Plex Sans (variable) with IBM Plex Mono for IDs, counts and
  code. Both are self-hosted through Fontsource; OFL license texts are in
  `public/fonts/`.
- **Primitives** are dependency-light and accessible by default: labelled
  inputs, focus-visible rings from the global rule, a focus-trapped Dialog,
  keyboard-navigable Tabs, and a polite live region for toasts.

Taste rules for new UI: one subject per page, group labels with their values,
prefer hairlines and space over shadows, one primary action, no decorative
badges or gradients, and always design the loading, empty and error state.

## API client

`src/lib/api.ts` exports a typed `api` object:

```ts
api.health()                      GET  /health
api.tasks()                       GET  /tasks
api.stats()                       GET  /stats
api.schedules.list(filters)        GET  /schedules?limit=&offset=
api.schedules.get(id)             GET  /schedules/{id}
api.schedules.create(input)        POST /schedules
api.schedules.update(id, input)    PATCH /schedules/{id}
api.schedules.remove(id)           DELETE /schedules/{id}
api.schedules.pause(id)            POST /schedules/{id}/pause
api.schedules.resume(id)           POST /schedules/{id}/resume
api.schedules.runNow(id)           POST /schedules/{id}/run-now
api.runs.list(filters)             GET  /runs?schedule_id=&status=&limit=&offset=
api.runs.get(id)                  GET  /runs/{id}
api.workflows.list(filters)        GET  /workflows?status=&limit=&offset=
api.workflows.graph(id)            GET  /workflows/{id}/graph
```

The list methods return the paginated envelope
`{data: [...], meta: {limit, offset, total}}`; the other methods return the
resource directly.

- Base URL is `/api` (Vite proxies it to `http://localhost:8000` in dev).
  Override with `VITE_API_BASE_URL`.
- Errors are normalized to `{ code, message, hint? }` from the shared envelope
  `{"error": {"code", "message", "hint"?}}`; FastAPI `detail` responses and
  network failures are folded into the same shape via `normalizeError`.
- Triggers are discriminated unions: `{kind:"cron", expr, timezone}`,
  `{kind:"interval", seconds}`, `{kind:"once", run_at}`.

Success payload shapes for stats, schedules and runs are the frontend's
canonical reading in `src/types/api.ts`, reconciled with `taskflow.webadmin`
(`Stats` nests `schedules`, `runs` and `upcoming`; schedules expose
`task_name`, `enabled`, `next_fire_at`, `queue`, `description` and `stats`).
Paginated list envelopes keep the generated `PageMeta` and list query
parameters are re-exported from `src/api/schema.d.ts` (`npm run
generate:api`). Coordinate shape changes with the backend service before
changing them.

## Routes

| Path | Page |
| --- | --- |
| `/` | Dashboard |
| `/schedules` | Schedule list |
| `/schedules/new` | Schedule composer |
| `/schedules/:id` | Schedule detail + editor |
| `/runs` | Run list (`features/runs`) |
| `/runs/:id` | Run detail |
| `/settings` | Settings |
| `*` | 404 |

Navigation lives in `src/lib/navigation.ts`; breadcrumbs are derived from the
location in `components/layout/Breadcrumbs.tsx`. Cross-links keep the URL shape
in one place (`features/runs/lib/links.ts`): schedule pages deep-link into
`/runs?schedule_id=<id>`, run pages link back to their schedule, and the
dashboard links into schedules, runs and settings.

## Conventions

- **TypeScript is strict** (`tsconfig.json`: `strict`, `noUnusedLocals`,
  `noUnusedParameters`, `noFallthroughCasesInSwitch`). `npm run build` runs
  `tsc --noEmit` before Vite, so a type error fails the build.
- **Semantic tokens only.** Components use Tailwind names wired to
  `tokens.css` (`bg-surface`, `text-muted`, `border-line`); no raw hex values,
  and every new surface must be checked in both light and dark.
- **One cache shape per key.** List queries cache the API envelope
  (`SchedulePage`, `RunPage`), so optimistic updates go through
  `features/schedules/cache.ts` (`updateScheduleInPage`,
  `removeScheduleFromPage`, `prependRunToPage`) instead of replacing the cache
  with a bare array. Replacing the envelope was the source of the QA bugs
  fixed in `docs/qa.md`.
- **Every page designs four states:** loading (skeleton), empty (actionable
  `EmptyState`), error (`ErrorState` with retry from the normalized
  `{code, message, hint}`) and success. Polling only runs while a run is active
  and the tab is visible.
- **Accessible by default:** one `h1` per page from `PageHeader`, cards as
  `h2`, labelled inputs with `aria-describedby` errors, focus-trapped dialogs
  and drawers that restore focus, a skip link, and a polite toast region.
- **Responsive at 390 px and 320 px:** tables scroll horizontally rather than
  widening the document, filters stack, and page actions wrap below the title.
- Keep page-specific pieces next to the page or in the matching feature folder;
  shared primitives belong in `components/ui`.

## Adding a feature page

1. Replace the placeholder in `src/pages/<Name>Page.tsx` and delete its
   `TODO(feature)` marker.
2. Add read hooks and query keys in `src/lib/queries.ts` (reuse `api` methods).
3. Regenerate `src/api/schema.d.ts` if the backend contract changed, and
   re-export any new types from `src/types/api.ts`.
4. Add the destination to `src/lib/navigation.ts` if it should appear in the
   sidebar or command palette (nested routes usually only need a breadcrumb).
5. Compose from `components/ui` primitives; keep page-specific pieces next to
   the page or in a feature folder.
6. Cover loading, empty, error and success states, keyboard flow and the
   narrow (390px) layout.

## Performance and bundle budgets

The console ships as several chunks instead of one bundle:

- **Routes are lazy.** `src/App.tsx` keeps the dashboard (the landing route) in
  the entry chunk and loads every other page with `React.lazy` +
  `Suspense`. `RouteFallback` renders inside the shell, so navigating never
  blanks the frame. Nothing preloads the lazy routes; only the dashboard's
  static imports get `modulepreload` links from Vite.
- **Vendors are pinned to named chunks** in `vite.config.ts`
  (`manualChunks`): `react` (react, react-dom, scheduler), `router`
  (react-router-dom), `query` (@tanstack/react-query) and `icons`
  (lucide-react). These change far less often than app code, so a page deploy
  only invalidates the page chunk and browsers keep the vendors cached. Rollup
  assigns each module to exactly one chunk - nothing is duplicated across
  chunks. Chart or table libraries, when added, belong in their own vendor
  chunk imported only from lazy routes.

### Byte budget (enforced)

`scripts/bundle-budget.mjs` reads the production build's Vite manifest and
fails when a gzip budget in `bundle-budget.json` is exceeded. "Initial" means
what the dashboard route loads: the entry chunk, its static vendor imports and
CSS. Lazy route chunks are reported but not counted.

| Budget | Limit | Why |
| --- | --- | --- |
| Initial JS | 100 KB gzip | The dashboard currently loads ~88 KB; ~15% headroom catches accidental eager imports without blocking normal feature work. |
| Initial CSS | 10 KB gzip | Currently ~7.3 KB. |
| Total JS (all routes) | 135 KB gzip | Currently ~130 KB. Raised from 125 KB for the workflows slice (~7 KB, mostly lazy; the app was at ~124 KB before it); keeps the whole app from creeping up unnoticed. |

```bash
npm run build        # typecheck + production build
npm run budget       # check dist/ against bundle-budget.json
npm run build:analyze  # build + dist/bundle-report.html treemap
```

Raise a budget deliberately in the same PR that needs it, and say why.

### Lighthouse budget

`lighthouserc.cjs` runs Lighthouse against the preview build of the dashboard
(desktop emulation, since this is a desktop admin console) and asserts the
performance score, FCP, LCP, TBT, CLS and total byte weight. CI runs it after
the build; locally:

```bash
npm run build && npm run lighthouse
```

On a heavily loaded machine the timing assertions can fail spuriously - override
thresholds for a local run, e.g.
`LHCI_PERF_MIN=0.5 LHCI_TBT_MAX=6000 npm run lighthouse`. CI uses the defaults.
Reports land in `dist/lighthouse/`.

## Testing

Vitest and Testing Library run the console's unit and component tests in a
jsdom environment:

```bash
npm ci               # once, or when dependencies change
npm test             # vitest run - what CI runs
npm run test:watch   # re-run changed tests while developing
npm run typecheck    # tsc --noEmit
npm run build        # typecheck + production build
npm run budget       # check dist/ against bundle-budget.json
```

Tests live next to the code as `*.test.ts(x)` under `src/`; the setup file is
`src/test/setup.ts`. Suites cover the shared status mapping, the API client's
error envelope and query serialization, shared UI components (`ErrorState`,
`EmptyState`, `RunStatusBadge`) and the paginated cache helpers used by the
schedule mutations. The `web` job in `.github/workflows/ci.yml` (Node 22) runs
`npm ci`, `npm test`, `npm run build`, the bundle budget and the Lighthouse
budget.

This repository is CI-only for the test suite: do not run `npm test` locally on
the shared machine; push a branch and let GitHub Actions be the gate. Manual
browser checks (dev server or the built SPA served by `taskflow.webadmin`) are
allowed and are recorded in [`docs/qa.md`](docs/qa.md).

## Known gaps

- The console assumes the admin API is reachable and trusted (no auth UI). The
  remote submission endpoints are exercised with the CLI/client, not a console
  page.
- The run history pages client-side over the newest 100 runs (the API has
  `limit`/`offset`, but the console currently fetches one window); the pagination
  footer says how many were loaded.
- `GET /api/schedules` reports `stats.run_count`/`last_fire_at` from the
  persisted schedule record, which does not count `run-now` dispatches. The
  detail page shows the backend value as-is next to the recent runs table.
- The Lighthouse timing assertions can fail on a heavily loaded machine; CI
  uses the defaults.
