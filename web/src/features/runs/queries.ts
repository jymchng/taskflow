import { useQuery } from "@tanstack/react-query";

import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import { isRunActive } from "@/features/runs/lib/status";
import { api } from "@/lib/api";
import { queryKeys } from "@/lib/queries";
import type { RunFilters } from "@/types/api";

/** Poll cadence while a visible run is still moving. */
export const RUN_POLL_INTERVAL_MS = 5_000;

/**
 * The runs API has no offset parameter, so the table pages over a fetched
 * window. 100 keeps several pages available without a heavy request.
 */
export const RUNS_FETCH_LIMIT = 100;

/** Run history for the current filters, polling only while runs are active. */
export function useRunsQuery(filters: RunFilters) {
  const visible = useDocumentVisible();

  return useQuery({
    queryKey: queryKeys.runs(filters),
    queryFn: ({ signal }) => api.runs.list(filters, signal),
    refetchInterval: (query) => {
      if (!visible) return false;
      const runs = query.state.data;
      return runs?.data.some((run) => isRunActive(run.status))
        ? RUN_POLL_INTERVAL_MS
        : false;
    },
  });
}

/** One run, polling while it is queued/running and the tab is visible. */
export function useRunQuery(id: string | undefined) {
  const visible = useDocumentVisible();

  return useQuery({
    queryKey: queryKeys.run(id ?? ""),
    queryFn: ({ signal }) => api.runs.get(id ?? "", signal),
    enabled: Boolean(id),
    refetchInterval: (query) =>
      visible && isRunActive(query.state.data?.status)
        ? RUN_POLL_INTERVAL_MS
        : false,
  });
}

/**
 * Related schedule for a run (name, trigger, status). A missing or deleted
 * schedule is a soft failure: the run detail still renders.
 */
export function useRunScheduleQuery(id: string | null | undefined) {
  return useQuery({
    queryKey: queryKeys.schedule(id ?? ""),
    queryFn: ({ signal }) => api.schedules.get(id ?? "", signal),
    enabled: Boolean(id),
    retry: false,
  });
}
