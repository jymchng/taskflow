import { ArrowUpRight, History } from "lucide-react";
import { Link } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  EmptyState,
  Skeleton,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui";
import { normalizeError } from "@/lib/api";
import {
  formatDateTime,
  formatDuration,
  formatRelative,
  shortId,
} from "@/lib/format";
import { useScheduleRuns } from "@/lib/queries";
import type { Schedule } from "@/types/api";
import { RunStatusBadge } from "@/features/schedules/ScheduleStateBadge";
import { SCHEDULE_RUNS_LIMIT } from "@/features/schedules/useScheduleMutations";

function errorText(error: unknown): string | null {
  if (!error) return null;
  if (typeof error === "string") return error;
  if (typeof error === "object" && "message" in error) {
    return String((error as { message: unknown }).message);
  }
  return null;
}

/** Recent runs for one schedule, with a link to the filtered run list. */
export function ScheduleRunsCard({ schedule }: { schedule: Schedule }) {
  const runsQuery = useScheduleRuns(schedule.id, SCHEDULE_RUNS_LIMIT);
  const runs = runsQuery.data?.data ?? [];
  const runsHref = `/runs?schedule_id=${encodeURIComponent(schedule.id)}`;

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle as="h2">Recent runs</CardTitle>
          <CardDescription>
            Newest first, from{" "}
            <span className="font-mono text-2xs">/api/runs?schedule_id=…</span>
          </CardDescription>
        </div>
        <Link
          to={runsHref}
          className="inline-flex shrink-0 items-center gap-1 rounded-sm text-sm font-medium text-accent transition-colors hover:text-accent-strong"
        >
          All runs
          <ArrowUpRight aria-hidden="true" className="size-3.5" />
        </Link>
      </CardHeader>
      <CardContent className="px-0 pb-0 pt-3">
        {runsQuery.isLoading ? (
          <div className="flex flex-col gap-2 px-4 pb-4">
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-2/3" />
          </div>
        ) : runsQuery.error ? (
          <div className="px-4 pb-4">
            <ErrorState
              compact
              title="Couldn't load runs"
              error={normalizeError(runsQuery.error)}
              onRetry={() => void runsQuery.refetch()}
            />
          </div>
        ) : runs.length === 0 ? (
          <div className="px-4 pb-4">
            <EmptyState
              icon={<History aria-hidden="true" className="size-4" />}
              title="No runs yet"
              description="Run it now or wait for the next fire; executions will show up here."
            />
          </div>
        ) : (
          <Table>
            <TableHeader>
              <TableRow className="hover:bg-transparent">
                <TableHead>Status</TableHead>
                <TableHead>Started</TableHead>
                <TableHead className="hidden sm:table-cell">Duration</TableHead>
                <TableHead className="hidden md:table-cell">Tries</TableHead>
                <TableHead className="hidden lg:table-cell">Error</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {runs.map((run) => {
                const runError = errorText(run.error);
                return (
                  <TableRow key={run.id}>
                    <TableCell className="min-w-[8rem]">
                      <div className="flex flex-col items-start gap-0.5">
                        <RunStatusBadge status={run.status} />
                        <Link
                          to={`/runs/${encodeURIComponent(run.id)}`}
                          title={run.id}
                          className="max-w-[9rem] truncate rounded-sm font-mono text-2xs text-subtle transition-colors hover:text-accent"
                        >
                          {shortId(run.id, 12)}
                        </Link>
                      </div>
                    </TableCell>
                    <TableCell className="whitespace-nowrap">
                      <span
                        className="text-sm text-ink"
                        title={formatDateTime(
                          run.started_at ?? run.scheduled_for,
                        )}
                      >
                        {formatRelative(run.started_at ?? run.scheduled_for)}
                      </span>
                    </TableCell>
                    <TableCell className="hidden whitespace-nowrap sm:table-cell">
                      <span className="text-sm text-muted" data-numeric>
                        {formatDuration(run.duration_ms)}
                      </span>
                    </TableCell>
                    <TableCell className="hidden md:table-cell">
                      <span className="text-sm text-muted" data-numeric>
                        {run.attempts ?? "—"}
                      </span>
                    </TableCell>
                    <TableCell className="hidden max-w-[18rem] lg:table-cell">
                      {runError ? (
                        <span
                          className="block truncate text-xs text-danger"
                          title={runError}
                        >
                          {runError}
                        </span>
                      ) : (
                        <span className="text-xs text-subtle">—</span>
                      )}
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        )}
      </CardContent>
    </Card>
  );
}
