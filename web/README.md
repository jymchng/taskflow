# taskflow console (`web/`)

The web console for taskflow: a Vite + React 18 + TypeScript + Tailwind app that
talks to the FastAPI admin service under `/api`.

This is the **foundation** - design system, app shell, API client, dashboard and
settings. Schedule and run routes are placeholders marked `TODO(feature)` for
the feature slices that replace them.

## Quick start

Requires Node 22+.

```bash
npm install
npm run dev        # http://localhost:5173, /api proxied to http://localhost:8000
npm run build      # typecheck + production build into dist/
npm run preview    # serve dist/ on :4173
npm run typecheck  # tsc --noEmit only
```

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
    pages/                   one component per route
    lib/
      api.ts                 typed fetch client + error normalization
      queries.ts             query keys and read hooks (TanStack Query)
      format.ts              dates, durations, trigger labels
      status.ts              status -> badge tone mapping
      navigation.ts          sidebar + command palette destinations
      query.ts               shared QueryClient
      cn.ts                  clsx + tailwind-merge
    providers/theme.tsx      light/dark/system preference
    types/api.ts             shared API contract types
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
api.schedules.list(filters)        GET  /schedules
api.schedules.get(id)             GET  /schedules/{id}
api.schedules.create(input)        POST /schedules
api.schedules.update(id, input)    PATCH /schedules/{id}
api.schedules.remove(id)           DELETE /schedules/{id}
api.schedules.pause(id)            POST /schedules/{id}/pause
api.schedules.resume(id)           POST /schedules/{id}/resume
api.schedules.runNow(id)           POST /schedules/{id}/run-now
api.runs.list(filters)             GET  /runs?schedule_id=&status=&limit=
api.runs.get(id)                  GET  /runs/{id}
```

- Base URL is `/api` (Vite proxies it to `http://localhost:8000` in dev).
  Override with `VITE_API_BASE_URL`.
- Errors are normalized to `{ code, message, hint? }` from the shared envelope
  `{"error": {"code", "message", "hint"?}}`; FastAPI `detail` responses and
  network failures are folded into the same shape via `normalizeError`.
- Triggers are discriminated unions: `{kind:"cron", expr, timezone}`,
  `{kind:"interval", seconds}`, `{kind:"once", run_at}`.

Success payload shapes for stats, schedules and runs are not pinned field by
field in the shared contract; `src/types/api.ts` is the frontend's canonical
reading, reconciled with `taskflow.webadmin` (`Stats` nests `schedules`,
`runs` and `upcoming`; schedules expose `task_name`, `enabled`,
`next_fire_at`, `queue`, `description` and `stats`). Coordinate with the
backend service before changing them.

## Routes

| Path | Page | State |
| --- | --- | --- |
| `/` | Dashboard | built |
| `/schedules` | Schedule list | built |
| `/schedules/new` | Schedule composer | built |
| `/schedules/:id` | Schedule detail + editor | built |
| `/runs` | Run list | placeholder |
| `/runs/:id` | Run detail | placeholder |
| `/settings` | Settings | built |
| `*` | 404 | built |

Navigation lives in `src/lib/navigation.ts`; breadcrumbs are derived from the
location in `components/layout/Breadcrumbs.tsx`.

## Adding a feature page

1. Replace the placeholder in `src/pages/<Name>Page.tsx` and delete its
   `TODO(feature)` marker.
2. Add read hooks and query keys in `src/lib/queries.ts` (reuse `api` methods).
3. Extend `src/types/api.ts` for any new response shapes.
4. Add the destination to `src/lib/navigation.ts` if it should appear in the
   sidebar or command palette (nested routes usually only need a breadcrumb).
5. Compose from `components/ui` primitives; keep page-specific pieces next to
   the page or in a feature folder.
6. Cover loading, empty, error and success states, keyboard flow and the
   narrow (390px) layout.

## Testing

There is no local test runner in this slice. `npm run typecheck` and
`npm run build` are the local sanity checks; the authoritative gate is the
`web` job in `.github/workflows/ci.yml` (Node 22, `npm ci`, `npm run build`).

## Known gaps

- Runs routes are still placeholders; schedule runs link into them.
- The console assumes the admin API is reachable and trusted (no auth UI).
- No component-test harness yet; the schedules slice documents a manual
  checklist in `docs/schedules.md` instead.
