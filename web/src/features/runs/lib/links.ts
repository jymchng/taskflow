/**
 * Route helpers for the runs feature. Schedule pages deep-link into the run
 * history with `/runs?schedule_id=<id>`; keeping the URL shape in one place
 * stops the two features from drifting.
 */

export interface RunsLinkFilters {
  scheduleId?: string | null;
  status?: string | null;
  q?: string | null;
}

export function runHref(id: string): string {
  return `/runs/${encodeURIComponent(id)}`;
}

export function scheduleHref(id: string): string {
  return `/schedules/${encodeURIComponent(id)}`;
}

export function runsHref(filters: RunsLinkFilters = {}): string {
  const params = new URLSearchParams();
  if (filters.scheduleId) params.set("schedule_id", filters.scheduleId);
  if (filters.status) params.set("status", filters.status);
  if (filters.q) params.set("q", filters.q);
  const query = params.toString();
  return query ? `/runs?${query}` : "/runs";
}
