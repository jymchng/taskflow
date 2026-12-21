import { ChevronRight, History } from "lucide-react";
import { Link } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import {
  Badge,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  EmptyState,
  Skeleton,
} from "@/components/ui";
import { normalizeError } from "@/lib/api";
import {
  formatDateTime,
  formatDuration,
  formatRelative,
} from "@/lib/format";
import { useRecentRuns } from "@/lib/queries";
import { statusLabel, toneForStatus } from "@/lib/status";

function runTitle(run: {
  schedule_name?: string | null;
  task_name?: string;
}): string {
  return run.schedule_name || run.task_name || "Manual run";
}

/** Latest executions, each linking to its run detail. */
export function RecentActivity() {
  const { data, error, isLoading, refetch } = useRecentRuns(8);
  const runs = data?.slice(0, 8) ?? [];

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Recent activity</CardTitle>
          <CardDescription>The last runs reported by /api/runs.</CardDescription>
        </div>
        <History aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="px-0 pb-1 pt-2">
        {isLoading ? (
          <div className="flex flex-col gap-2 px-4 py-2">
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-2/3" />
          </div>
        ) : error ? (
          <div className="px-4 pb-3">
            <ErrorState
              compact
              error={normalizeError(error)}
              onRetry={() => void refetch()}
            />
          </div>
        ) : runs.length === 0 ? (
          <div className="px-4 pb-3">
            <EmptyState
              icon={<History aria-hidden="true" className="size-4" />}
              title="No runs yet"
              description="Runs appear here once a schedule fires or a task is enqueued."
            />
          </div>
        ) : (
          <ul className="divide-y divide-line">
            {runs.map((run) => (
              <li key={run.id}>
                <Link
                  to={`/runs/${encodeURIComponent(run.id)}`}
                  className="flex items-center gap-3 px-4 py-2.5 transition-colors hover:bg-surface-2/60"
                >
                  <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                    <span className="flex min-w-0 items-center gap-2">
                      <span className="truncate text-sm font-medium text-ink">
                        {runTitle(run)}
                      </span>
                      <Badge tone={toneForStatus(run.status)}>
                        {statusLabel(run.status)}
                      </Badge>
                    </span>
                    <span className="flex items-center gap-1.5 text-xs text-subtle">
                      <span title={formatDateTime(run.started_at ?? run.scheduled_for)}>
                        {formatRelative(run.started_at ?? run.scheduled_for)}
                      </span>
                      {run.duration_ms !== null &&
                        run.duration_ms !== undefined && (
                          <>
                            <span aria-hidden="true">·</span>
                            <span>{formatDuration(run.duration_ms)}</span>
                          </>
                        )}
                    </span>
                    {run.error && (
                      <span className="truncate text-xs text-danger">
                        {typeof run.error === "string"
                          ? run.error
                          : run.error.message}
                      </span>
                    )}
                  </span>
                  <ChevronRight
                    aria-hidden="true"
                    className="size-4 shrink-0 text-subtle"
                  />
                </Link>
              </li>
            ))}
          </ul>
        )}
      </CardContent>
    </Card>
  );
}
