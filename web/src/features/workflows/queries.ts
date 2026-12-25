import { keepPreviousData, useQuery } from "@tanstack/react-query";

import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import { isWorkflowActive } from "@/features/workflows/lib/status";
import { api } from "@/lib/api";
import { queryKeys } from "@/lib/queries";
import type { WorkflowFilters } from "@/types/api";

/** Poll cadence while a visible workflow is still moving. */
export const WORKFLOW_POLL_INTERVAL_MS = 5_000;

/** One page of workflow executions, polling while any of them is active. */
export function useWorkflowsQuery(filters: WorkflowFilters) {
  const visible = useDocumentVisible();

  return useQuery({
    queryKey: queryKeys.workflows(filters),
    queryFn: ({ signal }) => api.workflows.list(filters, signal),
    // Keeps the table and pager mounted, so paging does not drop focus.
    placeholderData: keepPreviousData,
    refetchInterval: (query) =>
      visible &&
      query.state.data?.data.some((item) => isWorkflowActive(item.status))
        ? WORKFLOW_POLL_INTERVAL_MS
        : false,
  });
}

/** One execution's graph, polling while it is active and the tab is visible. */
export function useWorkflowGraphQuery(id: string) {
  const visible = useDocumentVisible();

  return useQuery({
    queryKey: queryKeys.workflowGraph(id),
    queryFn: ({ signal }) => api.workflows.graph(id, signal),
    refetchInterval: (query) =>
      visible && isWorkflowActive(query.state.data?.status)
        ? WORKFLOW_POLL_INTERVAL_MS
        : false,
  });
}
