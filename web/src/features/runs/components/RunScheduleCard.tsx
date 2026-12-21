import { CalendarClock, History } from "lucide-react";
import { Link } from "react-router-dom";

import {
  Badge,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Skeleton,
  buttonStyles,
} from "@/components/ui";
import { CopyButton } from "@/features/runs/components/CopyButton";
import { Meta } from "@/features/runs/components/Meta";
import { Timestamp } from "@/features/runs/components/Timestamp";
import { runsHref, scheduleHref } from "@/features/runs/lib/links";
import { scheduleNextRunAt, scheduleTitle } from "@/features/runs/lib/schedule";
import { useRunScheduleQuery } from "@/features/runs/queries";
import { shortId, triggerLabel } from "@/lib/format";
import { statusLabel, toneForStatus } from "@/lib/status";

export interface RunScheduleCardProps {
  scheduleId: string | null;
  now: number;
}

/** The schedule behind a run, with links back to it and to its run history. */
export function RunScheduleCard({ scheduleId, now }: RunScheduleCardProps) {
  const scheduleQuery = useRunScheduleQuery(scheduleId);
  const schedule = scheduleQuery.data;

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Schedule</CardTitle>
          <CardDescription>The schedule that produced this run.</CardDescription>
        </div>
        <CalendarClock aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        {!scheduleId ? (
          <p className="text-sm text-muted">
            No schedule is linked to this run. It was dispatched directly, or its
            schedule was removed.
          </p>
        ) : scheduleQuery.isLoading ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-4 w-2/3" />
            <Skeleton className="h-4 w-1/3" />
            <Skeleton className="h-8 w-full" />
          </div>
        ) : (
          <>
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              {schedule ? (
                <>
                  <Link
                    to={scheduleHref(schedule.id)}
                    className="min-w-0 break-words rounded-sm text-sm font-medium text-ink transition-colors hover:text-accent"
                  >
                    {scheduleTitle(schedule)}
                  </Link>
                  <Badge tone={toneForStatus(schedule.status)} dot>
                    {statusLabel(schedule.status)}
                  </Badge>
                </>
              ) : (
                <span className="min-w-0 break-all font-mono text-xs text-ink">
                  {scheduleId}
                </span>
              )}
            </div>

            {schedule ? (
              <dl className="grid gap-3 sm:grid-cols-2">
                <Meta label="Trigger">{triggerLabel(schedule.trigger)}</Meta>
                <Meta label="Next run">
                  <Timestamp
                    value={scheduleNextRunAt(schedule)}
                    now={now}
                    fallback="No next run"
                  />
                </Meta>
              </dl>
            ) : (
              <p className="text-xs text-muted">
                Schedule details are unavailable right now; the id still links
                through.
              </p>
            )}

            <div className="flex min-w-0 items-center gap-1 text-subtle">
              <span className="truncate font-mono text-2xs" title={scheduleId}>
                {shortId(scheduleId, 18)}
              </span>
              <CopyButton value={scheduleId} label="Schedule ID" />
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <Link
                to={scheduleHref(scheduleId)}
                className={buttonStyles({ variant: "secondary", size: "sm" })}
              >
                Open schedule
              </Link>
              <Link
                to={runsHref({ scheduleId })}
                className={buttonStyles({ variant: "ghost", size: "sm" })}
              >
                <History aria-hidden="true" className="size-3.5" />
                All runs for this schedule
              </Link>
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
