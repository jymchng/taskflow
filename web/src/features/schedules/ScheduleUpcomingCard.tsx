import { ArrowUpRight, CalendarClock } from "lucide-react";
import { useMemo } from "react";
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
import { formatDateTime, formatRelative } from "@/lib/format";
import { useStats } from "@/lib/queries";
import type { Schedule } from "@/types/api";

interface UpcomingEntry {
  at: string;
  key: string;
}

/**
 * Upcoming fires for this schedule. `/api/stats` reports the scheduler's next
 * fire per schedule; `next_fire_at` on the schedule itself is the fallback.
 * No client-side cron projection is invented here.
 */
export function ScheduleUpcomingCard({ schedule }: { schedule: Schedule }) {
  const statsQuery = useStats();

  const entries = useMemo(() => {
    const map = new Map<string, UpcomingEntry>();
    const add = (at?: string | null) => {
      if (!at) return;
      const date = new Date(at);
      const key = Number.isNaN(date.getTime()) ? at : date.toISOString();
      if (!map.has(key)) map.set(key, { at, key });
    };

    for (const item of [
      ...(statsQuery.data?.upcoming ?? []),
      ...(statsQuery.data?.upcoming_runs ?? []),
    ]) {
      if (item.schedule_id === schedule.id) {
        add(item.next_fire_at ?? item.run_at);
      }
    }
    add(schedule.next_fire_at);

    return [...map.values()]
      .sort((a, b) => new Date(a.at).getTime() - new Date(b.at).getTime())
      .slice(0, 5);
  }, [statsQuery.data, schedule]);

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle as="h2">Upcoming</CardTitle>
          <CardDescription>
            Fire times the scheduler reports for this schedule.
          </CardDescription>
        </div>
        <CalendarClock aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        {statsQuery.isLoading ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-9 w-full" />
            <Skeleton className="h-9 w-2/3" />
          </div>
        ) : statsQuery.error ? (
          <ErrorState
            compact
            title="Couldn't load upcoming runs"
            error={normalizeError(statsQuery.error)}
            onRetry={() => void statsQuery.refetch()}
          />
        ) : entries.length === 0 ? (
          <EmptyState
            icon={<CalendarClock aria-hidden="true" className="size-4" />}
            title="Nothing upcoming"
            description={
              schedule.enabled
                ? "The scheduler hasn't reported a next fire for this schedule."
                : "Paused schedules don't fire until they are resumed."
            }
          />
        ) : (
          <ol className="flex flex-col">
            {entries.map((entry, index) => (
              <li
                key={entry.key}
                className="flex items-center justify-between gap-3 border-b border-line/70 py-2 first:pt-0 last:border-b-0 last:pb-0"
              >
                <div className="flex min-w-0 flex-col gap-0.5">
                  <span
                    className="truncate text-sm font-medium text-ink"
                    title={formatDateTime(entry.at)}
                  >
                    {formatRelative(entry.at)}
                  </span>
                  <span className="truncate text-xs text-subtle">
                    {formatDateTime(entry.at)}
                  </span>
                </div>
                {index === 0 && <Badge tone="accent">Next</Badge>}
              </li>
            ))}
          </ol>
        )}

        <Link
          to={`/runs?schedule_id=${encodeURIComponent(schedule.id)}`}
          className="inline-flex w-fit items-center gap-1 rounded-sm text-sm font-medium text-accent transition-colors hover:text-accent-strong"
        >
          Runs for this schedule
          <ArrowUpRight aria-hidden="true" className="size-3.5" />
        </Link>
      </CardContent>
    </Card>
  );
}
