import { useCallback, useMemo } from "react";
import { useSearchParams } from "react-router-dom";

import { SUBMISSIONS_DEFAULT_LIMIT } from "@/features/submissions/queries";
import { isKnownRunStatus } from "@/features/runs/lib/status";

/** Page sizes offered by the limit control (the API caps at 500). */
export const SUBMISSION_LIMIT_OPTIONS = [25, 50, 100, 200, 500] as const;

export interface SubmissionFilterState {
  /** Invocation state from `?status=`, validated against known states. */
  status: string;
  /** Task name from `?task=`, forwarded to the API. */
  task: string;
  /** Server-side window size from `?limit=`. */
  limit: number;
  /** Server-side page start from `?offset=`. */
  offset: number;
}

export interface SubmissionFiltersHandle {
  filters: SubmissionFilterState;
  hasFilters: boolean;
  update: (patch: Partial<SubmissionFilterState>, options?: { replace?: boolean }) => void;
  clear: () => void;
}

function parseLimit(raw: string | null): number {
  const value = Number(raw);
  return (SUBMISSION_LIMIT_OPTIONS as readonly number[]).includes(value)
    ? value
    : SUBMISSIONS_DEFAULT_LIMIT;
}

function parseOffset(raw: string | null): number {
  const value = Number(raw);
  return Number.isInteger(value) && value > 0 ? value : 0;
}

/**
 * Filter state kept in the URL so a filtered view is shareable and the back
 * button works. Unknown status values are ignored rather than forwarded to the
 * API (which would answer 422).
 */
export function useSubmissionFilters(): SubmissionFiltersHandle {
  const [searchParams, setSearchParams] = useSearchParams();

  const filters = useMemo<SubmissionFilterState>(() => {
    const rawStatus = (searchParams.get("status") ?? "").trim().toLowerCase();
    return {
      status: isKnownRunStatus(rawStatus) ? rawStatus : "",
      task: (searchParams.get("task") ?? "").trim(),
      limit: parseLimit(searchParams.get("limit")),
      offset: parseOffset(searchParams.get("offset")),
    };
  }, [searchParams]);

  const update = useCallback(
    (patch: Partial<SubmissionFilterState>, options: { replace?: boolean } = {}) => {
      setSearchParams(
        (previous) => {
          const next = new URLSearchParams(previous);
          const write = (key: string, value: string | undefined) => {
            if (value === undefined) return;
            const trimmed = value.trim();
            if (trimmed) next.set(key, trimmed);
            else next.delete(key);
          };
          write("status", patch.status);
          write("task", patch.task);
          if (patch.limit !== undefined) {
            if (patch.limit === SUBMISSIONS_DEFAULT_LIMIT) next.delete("limit");
            else next.set("limit", String(patch.limit));
          }
          // Changing what or how much is listed starts from the first page;
          // an explicit offset (the pager) wins.
          const resetsPage =
            patch.status !== undefined ||
            patch.task !== undefined ||
            patch.limit !== undefined;
          const offset =
            patch.offset !== undefined ? patch.offset : resetsPage ? 0 : undefined;
          if (offset !== undefined) {
            if (offset <= 0) next.delete("offset");
            else next.set("offset", String(offset));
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
    hasFilters: Boolean(filters.status || filters.task),
    update,
    clear,
  };
}
