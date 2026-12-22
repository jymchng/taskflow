import { RefreshCw, Send } from "lucide-react";
import { useState } from "react";

import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Card,
  EmptyState,
  Skeleton,
  Spinner,
} from "@/components/ui";
import { useNow } from "@/features/runs/hooks/use-now";
import { CancelSubmissionDialog } from "@/features/submissions/CancelSubmissionDialog";
import { isSubmissionActive } from "@/features/submissions/lib/status";
import { SubmissionDetailDialog } from "@/features/submissions/SubmissionDetailDialog";
import { SubmissionForm } from "@/features/submissions/SubmissionForm";
import { SubmissionsFilters } from "@/features/submissions/SubmissionsFilters";
import { SubmissionsPagination } from "@/features/submissions/SubmissionsPagination";
import { SubmissionsTable } from "@/features/submissions/SubmissionsTable";
import { useSubmissionsQuery } from "@/features/submissions/queries";
import { useSubmissionFilters } from "@/features/submissions/useSubmissionFilters";
import { normalizeError } from "@/lib/api";
import { useTasks } from "@/lib/queries";
import type { Submission } from "@/types/api";

/**
 * `/submissions` - submit a task remotely, then watch, inspect and cancel the
 * recent submissions the API reports.
 */
export function SubmissionsPage() {
  const { filters, hasFilters, update, clear } = useSubmissionFilters();
  const now = useNow();
  const tasksQuery = useTasks();
  const submissionsQuery = useSubmissionsQuery(filters);

  const [detailId, setDetailId] = useState<string | null>(null);
  const [cancelTarget, setCancelTarget] = useState<Submission | null>(null);

  const submissions = submissionsQuery.data ?? [];
  const activeCount = submissions.filter((item) =>
    isSubmissionActive(item.status),
  ).length;
  const error = submissionsQuery.error
    ? normalizeError(submissionsQuery.error)
    : null;

  const requestCancel = (submission: Submission) => {
    setDetailId(null);
    setCancelTarget(submission);
  };

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Submissions"
        description="Submit a registered task over the remote API, then follow its status, result and history."
        actions={
          <>
            {activeCount > 0 && (
              <span className="inline-flex items-center gap-1.5 text-xs text-muted">
                <span
                  aria-hidden="true"
                  className="size-1.5 animate-pulse rounded-full bg-info"
                />
                {activeCount} active
              </span>
            )}
            <Button
              variant="secondary"
              onClick={() => void submissionsQuery.refetch()}
              disabled={submissionsQuery.isFetching}
            >
              {submissionsQuery.isFetching ? (
                <Spinner size="sm" />
              ) : (
                <RefreshCw aria-hidden="true" className="size-3.5" />
              )}
              Refresh
            </Button>
          </>
        }
      />

      <SubmissionForm onView={setDetailId} />

      <SubmissionsFilters
        filters={filters}
        hasFilters={hasFilters}
        tasks={tasksQuery.data ?? []}
        onChange={update}
        onClear={clear}
      />

      <Card className="overflow-hidden" aria-busy={submissionsQuery.isLoading}>
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-line px-4 py-2.5">
          <p className="text-sm font-medium text-ink">
            Recent submissions{" "}
            <span className="text-muted" data-numeric>
              {submissions.length}
            </span>
          </p>
          <p className="text-xs text-subtle">
            Newest first · page size {filters.limit}
            {filters.offset > 0 ? ` · from ${filters.offset}` : ""}
          </p>
        </div>

        {submissionsQuery.isLoading ? (
          <div className="flex flex-col gap-2 p-4">
            {Array.from({ length: 5 }, (_, index) => (
              <Skeleton key={index} className="h-9 w-full" />
            ))}
          </div>
        ) : error ? (
          <div className="p-4">
            <ErrorState
              error={error}
              onRetry={() => void submissionsQuery.refetch()}
            />
          </div>
        ) : submissions.length === 0 ? (
          <div className="p-4">
            {hasFilters ? (
              <EmptyState
                icon={<Send aria-hidden="true" className="size-4" />}
                title="No submissions match these filters"
                description="Try a different status or task."
                action={
                  <Button variant="secondary" size="sm" onClick={clear}>
                    Clear filters
                  </Button>
                }
              />
            ) : (
              <EmptyState
                icon={<Send aria-hidden="true" className="size-4" />}
                title="No submissions yet"
                description="Submit a task above and it will appear here with its status and result."
              />
            )}
          </div>
        ) : (
          <SubmissionsTable
            submissions={submissions}
            now={now}
            onView={setDetailId}
            onRequestCancel={setCancelTarget}
          />
        )}

        {!submissionsQuery.isLoading &&
          !error &&
          (submissions.length > 0 || filters.offset > 0) && (
            <SubmissionsPagination
              limit={filters.limit}
              offset={filters.offset}
              rowCount={submissions.length}
              onChange={update}
            />
          )}
      </Card>

      <SubmissionDetailDialog
        submissionId={detailId}
        onOpenChange={setDetailId}
        onRequestCancel={requestCancel}
      />
      <CancelSubmissionDialog
        submission={cancelTarget}
        onOpenChange={setCancelTarget}
      />
    </div>
  );
}
