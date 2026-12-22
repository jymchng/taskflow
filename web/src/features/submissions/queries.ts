import { useQuery } from "@tanstack/react-query";

import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import { isSubmissionActive } from "@/features/submissions/lib/status";
import { api } from "@/lib/api";
import { queryKeys } from "@/lib/queries";
import type { SubmissionFilters } from "@/types/api";

/** Poll cadence while a visible submission is still moving. */
export const SUBMISSION_POLL_INTERVAL_MS = 5_000;

/** Default list size; the API accepts 1..500. */
export const SUBMISSIONS_DEFAULT_LIMIT = 50;

/** Recent submissions for the current filters, polling while any is active. */
export function useSubmissionsQuery(filters: SubmissionFilters) {
  const visible = useDocumentVisible();

  return useQuery({
    queryKey: queryKeys.submissions(filters),
    queryFn: ({ signal }) => api.submissions.list(filters, signal),
    refetchInterval: (query) => {
      if (!visible) return false;
      const submissions = query.state.data;
      return submissions?.some((item) => isSubmissionActive(item.status))
        ? SUBMISSION_POLL_INTERVAL_MS
        : false;
    },
  });
}

/** One submission, polling while it is active and the tab is visible. */
export function useSubmissionQuery(id: string | null | undefined) {
  const visible = useDocumentVisible();

  return useQuery({
    queryKey: queryKeys.submission(id ?? ""),
    queryFn: ({ signal }) => api.submissions.get(id as string, signal),
    enabled: Boolean(id),
    refetchInterval: (query) =>
      visible && isSubmissionActive(query.state.data?.status)
        ? SUBMISSION_POLL_INTERVAL_MS
        : false,
  });
}
