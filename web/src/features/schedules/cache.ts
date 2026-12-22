import type { Run, RunPage, Schedule, SchedulePage } from "@/types/api";

/**
 * Cache helpers for the paginated list envelopes. The console stores the whole
 * API page (`{data, meta}`) under a list query key, so optimistic updates must
 * edit `data` and keep `meta.total` in step instead of replacing the cache with
 * a bare array.
 */
export function updateScheduleInPage(
  page: SchedulePage | undefined,
  scheduleId: string,
  updater: (schedule: Schedule) => Schedule,
): SchedulePage | undefined {
  if (!page) return page;
  return {
    ...page,
    data: page.data.map((schedule) =>
      schedule.id === scheduleId ? updater(schedule) : schedule,
    ),
  };
}

export function removeScheduleFromPage(
  page: SchedulePage | undefined,
  scheduleId: string,
): SchedulePage | undefined {
  if (!page) return page;
  const data = page.data.filter((schedule) => schedule.id !== scheduleId);
  if (data.length === page.data.length) return page;
  return {
    ...page,
    data,
    meta: { ...page.meta, total: Math.max(0, page.meta.total - 1) },
  };
}

/** Put a freshly dispatched run at the top of one schedule's run page. */
export function prependRunToPage(
  page: RunPage | undefined,
  run: Run,
  limit: number,
): RunPage | undefined {
  if (!page) return page;
  return {
    ...page,
    data: [run, ...page.data].slice(0, limit),
    meta: { ...page.meta, total: page.meta.total + 1 },
  };
}
