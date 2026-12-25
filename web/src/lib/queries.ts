import { useQuery } from "@tanstack/react-query";

import { isRunActive } from "@/features/runs/lib/status";
import { api } from "@/lib/api";
import type {
  RunFilters,
  SubmissionFilters,
  WorkflowFilters,
} from "@/types/api";

/**
 * Query keys and read hooks for the console. Feature pages should extend this
 * file (and `queryKeys`) rather than inventing ad-hoc key arrays, so
 * invalidation stays predictable.
 */
export const queryKeys = {
  health: ["health"] as const,
  stats: ["stats"] as const,
  tasks: ["tasks"] as const,
  runs: (filters: RunFilters = {}) => ["runs", filters] as const,
  run: (id: string) => ["runs", id] as const,
  schedules: (filters: Record<string, unknown> = {}) =>
    ["schedules", filters] as const,
  schedule: (id: string) => ["schedules", id] as const,
  submissions: (filters: SubmissionFilters = {}) =>
    ["submissions", filters] as const,
  submission: (id: string) => ["submissions", id] as const,
  workflows: (filters: WorkflowFilters = {}) => ["workflows", filters] as const,
  workflowGraph: (id: string) => ["workflows", id, "graph"] as const,
};

export function useHealth() {
  return useQuery({
    queryKey: queryKeys.health,
    queryFn: ({ signal }) => api.health(signal),
    refetchInterval: 30_000,
  });
}

export function useStats() {
  return useQuery({
    queryKey: queryKeys.stats,
    queryFn: ({ signal }) => api.stats(signal),
    refetchInterval: 60_000,
  });
}

export function useRecentRuns(limit = 8) {
  return useQuery({
    queryKey: queryKeys.runs({ limit }),
    queryFn: ({ signal }) => api.runs.list({ limit }, signal),
  });
}

/** Registered task definitions, used by the schedule task picker. */
export function useTasks() {
  return useQuery({
    queryKey: queryKeys.tasks,
    queryFn: ({ signal }) => api.tasks(signal),
    staleTime: 60_000,
  });
}

/** Every schedule; the list page filters and pages client-side. */
export function useSchedules() {
  return useQuery({
    queryKey: queryKeys.schedules(),
    // The list page filters and pages client-side, so ask for the backend's
    // maximum page instead of silently stopping at the default 50.
    queryFn: ({ signal }) => api.schedules.list({ limit: 500 }, signal),
  });
}

export function useSchedule(id?: string) {
  return useQuery({
    queryKey: queryKeys.schedule(id ?? "none"),
    queryFn: ({ signal }) => api.schedules.get(id as string, signal),
    enabled: Boolean(id),
  });
}

/** Runs belonging to one schedule, newest first. */
export function useScheduleRuns(scheduleId?: string, limit = 20) {
  return useQuery({
    queryKey: queryKeys.runs({ schedule_id: scheduleId, limit }),
    queryFn: ({ signal }) =>
      api.runs.list({ schedule_id: scheduleId, limit }, signal),
    enabled: Boolean(scheduleId),
    // Follow a dispatched run until it settles; idle schedules stay static.
    refetchInterval: (query) => {
      const runs = query.state.data;
      const pending = runs?.data.some(
        (run) => run.status === "queued" || run.status === "running",
      );
      return pending ? 5_000 : false;
    },
  });
}

/**
 * A wide slice of recent runs, used to show each schedule's latest run status
 * on the list page without a per-row request. Polls while a scheduled run is
 * active, so a status on screen does not stay "running" after the run ends.
 */
export function useLatestRuns(limit = 500) {
  return useQuery({
    queryKey: queryKeys.runs({ limit }),
    queryFn: ({ signal }) => api.runs.list({ limit }, signal),
    refetchInterval: (query) =>
      query.state.data?.data.some(
        (run) => run.schedule_id && isRunActive(run.status),
      )
        ? 5_000
        : false,
  });
}
