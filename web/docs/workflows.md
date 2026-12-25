# Workflows

The read-only workflow slice of the console: find a workflow execution, then
see its step graph and what each step is doing. See
[`docs/guides/workflows.md`](../../docs/guides/workflows.md) for workflows
themselves.

## Routes

| Path | Component | API |
| --- | --- | --- |
| `/workflows` | `WorkflowsList` | `GET /api/workflows?status=&limit=25&offset=` |
| `/workflows/:id` | `WorkflowDetail` | `GET /api/workflows/{id}/graph` |

## Files

```
web/src/features/workflows/
  lib/status.ts             known and active states, badge tones
  lib/layout.ts             layered left-to-right layout (no dependency)
  queries.ts                list and graph queries (+ polling)
  WorkflowStatusBadge.tsx   status pill for workflows, steps, compensations
  WorkflowsList.tsx         status filter, table, offset pager
  WorkflowDetail.tsx        page states, graph card, step list card
  WorkflowGraphView.tsx     SVG edges under HTML step buttons
  WorkflowStepList.tsx      the same graph as text, with errors and fan-out
```

## Behaviour

- **Layout.** A step's column is one past its deepest dependency. An edge that
  skips columns gets a lane in each, so it never hides behind another step.
- **Accessibility.** Status is written on every step, not only coloured. Each
  graph step is a button that moves focus to its entry in the step list; the
  SVG itself is hidden from assistive technology.
- **User data.** Step names, tasks and errors are rendered as text only.
- **Polling.** Every 5 s while a listed or open workflow is `running` or
  `compensating` and the tab is visible. A failed poll shows an error and
  keeps the last data.
- The status filter and offset live in the URL; invalid values are ignored.

## Known gaps

- Read-only: no start, cancel, retry or resume from the console.
- A `suspended` workflow does not poll, because it can wait indefinitely; use
  Refresh after resuming it.
- Steps do not link to their runs. The graph endpoint has no invocation ids;
  `GET /api/workflows/{id}` does.
- The list shows no times because the API does not return them.
