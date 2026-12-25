import {
  ArrowLeft,
  Boxes,
  CalendarClock,
  Copy,
  Info,
} from "lucide-react";
import { useParams, Link, useNavigate } from "react-router-dom";

import { ArgumentsNotice } from "@/components/common/ArgumentsNotice";
import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  EmptyState,
  Skeleton,
  buttonStyles,
  useToast,
} from "@/components/ui";
import { normalizeError } from "@/lib/api";
import {
  formatDateTime,
  formatNumber,
  formatRelative,
  shortId,
} from "@/lib/format";
import { useSchedule } from "@/lib/queries";
import { Fact } from "@/features/schedules/Fact";
import { ScheduleActions } from "@/features/schedules/ScheduleActions";
import { ScheduleRunsCard } from "@/features/schedules/ScheduleRunsCard";
import { ScheduleSettingsForm } from "@/features/schedules/ScheduleSettingsForm";
import { ScheduleStateBadge } from "@/features/schedules/ScheduleStateBadge";
import { ScheduleUpcomingCard } from "@/features/schedules/ScheduleUpcomingCard";
import { describeTrigger } from "@/features/schedules/trigger";

function DetailSkeleton() {
  return (
    <div className="flex flex-col gap-6" aria-busy="true" aria-label="Loading schedule">
      <div className="flex flex-col gap-3 border-b border-line pb-5">
        <Skeleton className="h-8 w-56 max-w-full" />
        <Skeleton className="h-4 w-80 max-w-full" />
      </div>
      <div className="grid gap-5 lg:grid-cols-[minmax(0,1.15fr)_minmax(0,0.85fr)] lg:items-start">
        <div className="flex min-w-0 flex-col gap-5">
          <Skeleton className="h-56 w-full rounded-lg" />
          <Skeleton className="h-72 w-full rounded-lg" />
        </div>
        <div className="flex min-w-0 flex-col gap-5">
          <Skeleton className="h-80 w-full rounded-lg" />
          <Skeleton className="h-52 w-full rounded-lg" />
        </div>
      </div>
    </div>
  );
}

export function ScheduleDetailPage() {
  const { id } = useParams<{ id: string }>();
  const navigate = useNavigate();
  const { toast } = useToast();
  const scheduleQuery = useSchedule(id);

  if (scheduleQuery.isLoading) return <DetailSkeleton />;

  const schedule = scheduleQuery.data;
  const error = scheduleQuery.error
    ? normalizeError(scheduleQuery.error)
    : null;

  // Only a failed first load replaces the page. Once there is data, a failed
  // refetch must not unmount the settings form, which may hold unsaved edits.
  if (error && !schedule) {
    const notFound =
      error.code === "schedule_not_found" || error.code === "not_found";
    return (
      <div className="flex flex-col gap-6">
        <PageHeader
          title="Schedule"
          description="This schedule couldn't be loaded."
          actions={
            <Link
              to="/schedules"
              className={buttonStyles({ variant: "secondary" })}
            >
              <ArrowLeft aria-hidden="true" className="size-4" />
              All schedules
            </Link>
          }
        />
        {notFound ? (
          <EmptyState
            icon={<CalendarClock aria-hidden="true" className="size-4" />}
            title="Schedule not found"
            description={`No schedule with id ${id ?? "unknown"} exists. It may have been deleted.`}
            action={
              <Link
                to="/schedules"
                className={buttonStyles({ variant: "secondary", size: "sm" })}
              >
                Back to schedules
              </Link>
            }
            className="py-16"
          />
        ) : (
          <ErrorState
            title="Couldn't load the schedule"
            error={error}
            onRetry={() => void scheduleQuery.refetch()}
          />
        )}
      </div>
    );
  }

  if (!schedule) return null;

  const trigger = describeTrigger(schedule.trigger);

  const copyId = async () => {
    try {
      await navigator.clipboard.writeText(schedule.id);
      toast({ title: "Schedule ID copied", description: schedule.id });
    } catch {
      toast({
        variant: "error",
        title: "Couldn't copy the ID",
        description: "Clipboard access was blocked by the browser.",
      });
    }
  };

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title={schedule.task_name}
        description={`Schedule ${shortId(schedule.id, 12)} · ${trigger.label}${trigger.detail ? ` · ${trigger.detail}` : ""}`}
        actions={
          <ScheduleActions
            schedule={schedule}
            presentation="buttons"
            onDeleted={() => navigate("/schedules", { replace: true })}
          />
        }
      />

      {error && (
        <ErrorState
          title="Couldn't refresh the schedule"
          error={error}
          onRetry={() => void scheduleQuery.refetch()}
        />
      )}

      <ArgumentsNotice
        reason={schedule.arguments_error}
        record="schedule"
        id={schedule.id}
      />

      <div className="flex flex-wrap items-center gap-2">
        <ScheduleStateBadge schedule={schedule} />
        <Badge tone="outline" className="gap-1">
          <Boxes aria-hidden="true" className="size-3" />
          {schedule.queue || "default"} queue
        </Badge>
        {schedule.next_fire_at && (
          <Badge tone="accent" className="gap-1">
            <CalendarClock aria-hidden="true" className="size-3" />
            Next {formatRelative(schedule.next_fire_at)}
          </Badge>
        )}
        <span className="text-xs text-subtle" data-numeric>
          {formatNumber(schedule.stats?.run_count)} runs recorded
        </span>
      </div>

      <div className="grid gap-5 lg:grid-cols-[minmax(0,1.15fr)_minmax(0,0.85fr)] lg:items-start">
        <div className="flex min-w-0 flex-col gap-5">
          <ScheduleSettingsForm schedule={schedule} />
          <ScheduleRunsCard schedule={schedule} />
        </div>

        <div className="flex min-w-0 flex-col gap-5">
          <Card>
            <CardHeader>
              <div className="flex flex-col gap-0.5">
                <CardTitle as="h2">Details</CardTitle>
                <CardDescription>Identity, delivery and timing.</CardDescription>
              </div>
              <Info aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
            </CardHeader>
            <CardContent>
              <dl className="flex flex-col">
                <Fact label="Task">{schedule.task_name}</Fact>
                <Fact label="Status">
                  <ScheduleStateBadge schedule={schedule} />
                </Fact>
                <Fact label="Queue" mono>
                  {schedule.queue || "default"}
                </Fact>
                <Fact label="Next fire">
                  {schedule.next_fire_at ? (
                    <>
                      <span className="block">
                        {formatDateTime(schedule.next_fire_at)}
                      </span>
                      <span className="block text-xs text-muted">
                        {formatRelative(schedule.next_fire_at)}
                      </span>
                    </>
                  ) : (
                    <span className="text-subtle">Not scheduled</span>
                  )}
                </Fact>
                <Fact label="Last fire">
                  {schedule.stats?.last_fire_at ? (
                    <>
                      <span className="block">
                        {formatDateTime(schedule.stats.last_fire_at)}
                      </span>
                      <span className="block text-xs text-muted">
                        {formatRelative(schedule.stats.last_fire_at)}
                      </span>
                    </>
                  ) : (
                    <span className="text-subtle">Never</span>
                  )}
                </Fact>
                <Fact label="Runs recorded" mono>
                  {formatNumber(schedule.stats?.run_count)}
                </Fact>
                <Fact label="Created">
                  {formatDateTime(schedule.created_at)}
                </Fact>
                <Fact label="Updated">
                  {formatDateTime(schedule.updated_at)}
                </Fact>
                <Fact label="Schedule ID" mono>
                  <span className="inline-flex max-w-full items-start gap-1.5">
                    <span className="break-all">{schedule.id}</span>
                    <Button
                      variant="ghost"
                      size="icon"
                      onClick={() => void copyId()}
                      aria-label="Copy schedule ID"
                      title="Copy schedule ID"
                      className="size-7 shrink-0"
                    >
                      <Copy aria-hidden="true" className="size-3.5" />
                    </Button>
                  </span>
                </Fact>
              </dl>
            </CardContent>
          </Card>

          <ScheduleUpcomingCard schedule={schedule} />
        </div>
      </div>
    </div>
  );
}
