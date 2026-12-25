import { useCallback, useMemo } from "react";
import { useSearchParams } from "react-router-dom";

import { isKnownRunStatus } from "@/features/runs/lib/status";

export interface RunsFilterState {
  /** Schedule id from `?schedule_id=` (deep links from the schedules pages). */
  scheduleId: string;
  /** Invocation state from `?status=`, validated against known states. */
  status: string;
  /** Client-side text filter from `?q=` (the API has no text parameter). */
  q: string;
}

export interface RunsFiltersHandle {
  filters: RunsFilterState;
  hasFilters: boolean;
  update: (patch: Partial<RunsFilterState>, options?: { replace?: boolean }) => void;
  clear: () => void;
}

/**
 * Filter state kept in the URL so a filtered history is shareable and the
 * browser's back button works. Unknown status values are ignored rather than
 * forwarded to the API (which would answer 422).
 */
export function useRunsFilters(): RunsFiltersHandle {
  const [searchParams, setSearchParams] = useSearchParams();

  const filters = useMemo<RunsFilterState>(() => {
    const rawStatus = (searchParams.get("status") ?? "").trim().toLowerCase();
    return {
      scheduleId: (searchParams.get("schedule_id") ?? "").trim(),
      status: isKnownRunStatus(rawStatus) ? rawStatus : "",
      q: searchParams.get("q") ?? "",
    };
  }, [searchParams]);

  const update = useCallback(
    (patch: Partial<RunsFilterState>, options: { replace?: boolean } = {}) => {
      setSearchParams(
        (previous) => {
          const next = new URLSearchParams(previous);
          const write = (key: string, value: string | undefined) => {
            if (value === undefined) return;
            const trimmed = value.trim();
            if (trimmed) next.set(key, trimmed);
            else next.delete(key);
          };
          write("schedule_id", patch.scheduleId);
          write("status", patch.status);
          // The search box shows this value, so trimming it here would eat
          // each space as it is typed. Matching trims instead.
          if (patch.q !== undefined) {
            if (patch.q.trim()) next.set("q", patch.q);
            else next.delete("q");
          }
          return next;
        },
        { replace: options.replace ?? true },
      );
    },
    [setSearchParams],
  );

  const clear = useCallback(() => {
    setSearchParams(new URLSearchParams(), { replace: true });
  }, [setSearchParams]);

  return {
    filters,
    hasFilters: Boolean(filters.scheduleId || filters.status || filters.q),
    update,
    clear,
  };
}
