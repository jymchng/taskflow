import { CalendarClock } from "lucide-react";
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
  formatRelative,
  formatTime,
  shortId,
  triggerLabel,
} from "@/lib/format";
import { useStats } from "@/lib/queries";

/** Closest fire times, straight from the scheduler's stats payload. */
export function UpcomingRuns() {
  const { data, error, isLoading, refetch } = useStats();

  const upcoming = [
    ...(data?.upcoming ?? []),
    ...(data?.upcoming_runs ?? []),
  ]
    .map((run) => ({ ...run, at: run.next_fire_at ?? run.run_at }))
    .filter((run): run is typeof run & { at: string } => Boolean(run.at))
    .sort((a, b) => new Date(a.at).getTime() - new Date(b.at).getTime())
    .slice(0, 6);

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Next up</CardTitle>
          <CardDescription>Upcoming fire times across schedules.</CardDescription>
        </div>
        <CalendarClock aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="px-0 pb-0 pt-3">
        {isLoading ? (
          <div className="flex flex-col gap-2 px-4 pb-4">
            <Skeleton className="h-5 w-full" />
            <Skeleton className="h-5 w-full" />
            <Skeleton className="h-5 w-2/3" />
          </div>
        ) : error ? (
          <div className="px-4 pb-4">
            <ErrorState
              compact
              error={normalizeError(error)}
              onRetry={() => void refetch()}
            />
          </div>
        ) : upcoming.length === 0 ? (
          <div className="px-4 pb-4">
            <EmptyState
              icon={<CalendarClock aria-hidden="true" className="size-4" />}
              title="No upcoming runs"
              description="Active schedules will show their next fire time here."
            />
          </div>
        ) : (
          <Table>
            <TableHeader>
              <TableRow className="hover:bg-transparent">
                <TableHead>When</TableHead>
                <TableHead>Schedule</TableHead>
                <TableHead className="hidden sm:table-cell">Trigger</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {upcoming.map((run) => (
                <TableRow key={`${run.schedule_id}-${run.at}`}>
                  <TableCell className="whitespace-nowrap">
                    <span
                      className="text-sm text-ink"
                      title={formatDateTime(run.at)}
                    >
                      {formatRelative(run.at)}
                    </span>
                    <span className="block text-xs text-subtle">
                      {formatTime(run.at)}
                    </span>
                  </TableCell>
                  <TableCell className="max-w-[16rem]">
                    <Link
                      to={`/schedules/${encodeURIComponent(run.schedule_id)}`}
                      className="block truncate text-sm font-medium text-ink transition-colors hover:text-accent"
                    >
                      {run.schedule_name || run.task_name || "Unnamed schedule"}
                    </Link>
                    <span className="block font-mono text-2xs text-subtle">
                      {shortId(run.schedule_id)}
                    </span>
                  </TableCell>
                  <TableCell className="hidden max-w-[14rem] truncate text-xs text-muted sm:table-cell">
                    {run.trigger ? triggerLabel(run.trigger) : "Scheduled fire"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </CardContent>
    </Card>
  );
}
