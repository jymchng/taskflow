import { useQuery } from "@tanstack/react-query";

import { api } from "@/lib/api";
import type { RunFilters } from "@/types/api";

/**
 * Query keys and read hooks for the console. Feature pages should extend this
 * file (and `queryKeys`) rather than inventing ad-hoc key arrays, so
 * invalidation stays predictable.
 */
export const queryKeys = {
  health: ["health"] as const,
  stats: ["stats"] as const,
  runs: (filters: RunFilters = {}) => ["runs", filters] as const,
  run: (id: string) => ["runs", id] as const,
  schedules: (filters: Record<string, unknown> = {}) =>
    ["schedules", filters] as const,
  schedule: (id: string) => ["schedules", id] as const,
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
