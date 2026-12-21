import { History, RefreshCw } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { Link } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Card,
  EmptyState,
  Skeleton,
  Spinner,
  buttonStyles,
} from "@/components/ui";
import { LiveIndicator } from "@/features/runs/components/LiveIndicator";
import { RunFilters } from "@/features/runs/components/RunFilters";
import { RunsPagination } from "@/features/runs/components/RunsPagination";
import { RunsTable } from "@/features/runs/components/RunsTable";
import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import { useNow } from "@/features/runs/hooks/use-now";
import { useRunsFilters } from "@/features/runs/hooks/use-runs-filters";
import { isRunActive, runMatchesText } from "@/features/runs/lib/status";
import { scheduleTitle } from "@/features/runs/lib/schedule";
import {
  RUNS_FETCH_LIMIT,
  useRunScheduleQuery,
  useRunsQuery,
} from "@/features/runs/queries";
import { normalizeError } from "@/lib/api";

const PAGE_SIZE = 10;

/** `/runs` - filterable, paginated run history with live polling. */
export function RunsHistory() {
  const { filters, hasFilters, update, clear } = useRunsFilters();
  const visible = useDocumentVisible();
  const now = useNow();

  const apiFilters = useMemo(
    () => ({
      schedule_id: filters.scheduleId || undefined,
      status: filters.status || undefined,
      limit: RUNS_FETCH_LIMIT,
    }),
    [filters.scheduleId, filters.status],
  );

  const runsQuery = useRunsQuery(apiFilters);
  const scheduleQuery = useRunScheduleQuery(filters.scheduleId || null);

  const loadedRuns = runsQuery.data?.data ?? [];
  const runs = useMemo(
    () => loadedRuns.filter((run) => runMatchesText(run, filters.q)),
    [loadedRuns, filters.q],
  );
  const activeCount = loadedRuns.filter((run) => isRunActive(run.status)).length;

  const [page, setPage] = useState(1);
  const pageCount = Math.max(1, Math.ceil(runs.length / PAGE_SIZE));

  // New filter: start at the first page. Shrinking data: clamp the page.
  useEffect(() => {
    setPage(1);
  }, [filters.scheduleId, filters.status, filters.q]);

  useEffect(() => {
    setPage((current) => Math.min(current, pageCount));
  }, [pageCount]);

  const pageRuns = runs.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);
  const truncated = loadedRuns.length >= RUNS_FETCH_LIMIT;

  const error = runsQuery.error ? normalizeError(runsQuery.error) : null;

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Runs"
        description="Executions across every schedule, newest first. A run is one task invocation the scheduler recorded."
        actions={
          <>
            {activeCount > 0 && visible && <LiveIndicator state="live" />}
            {activeCount > 0 && !visible && <LiveIndicator state="paused" />}
            <Button
              variant="secondary"
              onClick={() => void runsQuery.refetch()}
              disabled={runsQuery.isFetching}
            >
              {runsQuery.isFetching ? (
                <Spinner size="sm" />
              ) : (
                <RefreshCw aria-hidden="true" className="size-3.5" />
              )}
              Refresh
            </Button>
          </>
        }
      />

      <RunFilters
        filters={filters}
        hasFilters={hasFilters}
        onChange={update}
        onClear={clear}
        scheduleName={scheduleTitle(scheduleQuery.data)}
        scheduleLoading={scheduleQuery.isLoading}
      />

      <Card
        className="overflow-hidden"
        aria-busy={runsQuery.isLoading}
      >
        {!runsQuery.isLoading && !error && (
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-line px-4 py-2.5">
            <p className="text-sm font-medium text-ink">
              Results{" "}
              <span className="text-muted" data-numeric>
                {runs.length}
              </span>
            </p>
            <p className="text-xs text-muted">
              {activeCount > 0 ? (
                <span className="inline-flex items-center gap-1.5">
                  <span
                    aria-hidden="true"
                    className="size-1.5 animate-pulse rounded-full bg-info"
                  />
                  {activeCount} active
                </span>
              ) : loadedRuns.length > 0 ? (
                "All settled"
              ) : null}
            </p>
          </div>
        )}

        {runsQuery.isLoading ? (
          <div className="flex flex-col gap-2 p-4">
            {Array.from({ length: 6 }, (_, index) => (
              <Skeleton key={index} className="h-9 w-full" />
            ))}
          </div>
        ) : error ? (
          <div className="p-4">
            <ErrorState
              error={error}
              onRetry={() => void runsQuery.refetch()}
            />
          </div>
        ) : runs.length === 0 ? (
          hasFilters ? (
            <div className="p-4">
              <EmptyState
                icon={<History aria-hidden="true" className="size-4" />}
                title="No runs match these filters"
                description="Try a different status, schedule or search text."
                action={
                  <Button variant="secondary" size="sm" onClick={clear}>
                    Clear filters
                  </Button>
                }
              />
            </div>
          ) : (
            <div className="p-4">
              <EmptyState
                icon={<History aria-hidden="true" className="size-4" />}
                title="No runs yet"
                description="Runs appear here when a schedule fires, or when you trigger one with run-now."
                action={
                  <Link
                    to="/schedules"
                    className={buttonStyles({ variant: "secondary", size: "sm" })}
                  >
                    Browse schedules
                  </Link>
                }
              />
            </div>
          )
        ) : (
          <>
            <RunsTable runs={pageRuns} now={now} />
            <RunsPagination
              page={page}
              pageCount={pageCount}
              pageSize={PAGE_SIZE}
              total={runs.length}
              loaded={loadedRuns.length}
              truncated={truncated}
              onPageChange={setPage}
            />
          </>
        )}
      </Card>
    </div>
  );
}
