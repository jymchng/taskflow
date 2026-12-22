import {
  CalendarClock,
  ChevronLeft,
  ChevronRight,
  Plus,
  Search,
  SearchX,
  X,
} from "lucide-react";
import { useMemo, useState } from "react";
import { Link } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Card,
  EmptyState,
  Input,
  Select,
  Skeleton,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  buttonStyles,
} from "@/components/ui";
import { normalizeError } from "@/lib/api";
import { formatDateTime, formatRelative, shortId } from "@/lib/format";
import { useLatestRuns, useSchedules, useTasks } from "@/lib/queries";
import type { Run } from "@/types/api";
import { ScheduleActions } from "@/features/schedules/ScheduleActions";
import {
  RunStatusBadge,
  ScheduleStateBadge,
} from "@/features/schedules/ScheduleStateBadge";
import { describeTrigger } from "@/features/schedules/trigger";

const PAGE_SIZE = 10;

export function SchedulesListPage() {
  const schedulesQuery = useSchedules();
  const tasksQuery = useTasks();
  const runsQuery = useLatestRuns();

  const [search, setSearch] = useState("");
  const [stateFilter, setStateFilter] = useState("all");
  const [taskFilter, setTaskFilter] = useState("all");
  const [page, setPage] = useState(1);

  const schedules = schedulesQuery.data?.data ?? [];

  const latestRunBySchedule = useMemo(() => {
    const map = new Map<string, Run>();
    for (const run of runsQuery.data?.data ?? []) {
      if (run.schedule_id && !map.has(run.schedule_id)) {
        map.set(run.schedule_id, run);
      }
    }
    return map;
  }, [runsQuery.data]);

  const taskOptions = useMemo(() => {
    const names = new Set<string>();
    for (const schedule of schedules) names.add(schedule.task_name);
    for (const task of tasksQuery.data ?? []) names.add(task.name);
    return [...names].sort((a, b) => a.localeCompare(b));
  }, [schedules, tasksQuery.data]);

  const filtered = useMemo(() => {
    const term = search.trim().toLowerCase();
    return schedules.filter((schedule) => {
      if (stateFilter === "enabled" && !schedule.enabled) return false;
      if (stateFilter === "paused" && schedule.enabled) return false;
      if (taskFilter !== "all" && schedule.task_name !== taskFilter) {
        return false;
      }
      if (!term) return true;
      const trigger = describeTrigger(schedule.trigger);
      const haystack = [
        schedule.task_name,
        schedule.id,
        schedule.queue ?? "",
        schedule.description ?? "",
        trigger.label,
        trigger.detail ?? "",
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(term);
    });
  }, [schedules, search, stateFilter, taskFilter]);

  const pageCount = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  const currentPage = Math.min(page, pageCount);
  const start = (currentPage - 1) * PAGE_SIZE;
  const visible = filtered.slice(start, start + PAGE_SIZE);

  const hasFilters =
    search.trim() !== "" || stateFilter !== "all" || taskFilter !== "all";
  const clearFilters = () => {
    setSearch("");
    setStateFilter("all");
    setTaskFilter("all");
    setPage(1);
  };

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Schedules"
        description="Every persisted schedule, with its trigger, next fire and latest run."
        actions={
          <Link
            to="/schedules/new"
            className={buttonStyles({ variant: "primary" })}
          >
            <Plus aria-hidden="true" className="size-4" />
            New schedule
          </Link>
        }
      />

      <div className="flex flex-col gap-3">
        <div className="flex flex-col gap-2 sm:flex-row sm:flex-wrap sm:items-center">
          <div className="relative w-full sm:max-w-xs">
            <Search
              aria-hidden="true"
              className="pointer-events-none absolute left-2.5 top-1/2 size-3.5 -translate-y-1/2 text-subtle"
            />
            <Input
              aria-label="Filter schedules"
              placeholder="Task, id, queue, trigger…"
              value={search}
              onChange={(event) => {
                setSearch(event.target.value);
                setPage(1);
              }}
              className="pl-8"
            />
          </div>

          <div className="sm:w-44">
            <Select
              aria-label="Filter by enabled state"
              value={stateFilter}
              onChange={(event) => {
                setStateFilter(event.target.value);
                setPage(1);
              }}
            >
              <option value="all">All states</option>
              <option value="enabled">Enabled only</option>
              <option value="paused">Paused or disabled</option>
            </Select>
          </div>

          <div className="sm:w-52">
            <Select
              aria-label="Filter by task"
              value={taskFilter}
              onChange={(event) => {
                setTaskFilter(event.target.value);
                setPage(1);
              }}
            >
              <option value="all">All tasks</option>
              {taskOptions.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </Select>
          </div>

          {hasFilters && (
            <Button variant="ghost" size="sm" onClick={clearFilters}>
              <X aria-hidden="true" className="size-3.5" />
              Clear
            </Button>
          )}

          <p
            className="text-xs text-subtle sm:ml-auto"
            aria-live="polite"
            data-numeric
          >
            {schedulesQuery.isLoading
              ? "Loading schedules…"
              : `${filtered.length} of ${schedules.length} schedules`}
          </p>
        </div>

        {schedulesQuery.isLoading ? (
          <Card>
            <div className="flex flex-col gap-3 p-4">
              {Array.from({ length: 6 }).map((_, index) => (
                <Skeleton key={index} className="h-10 w-full" />
              ))}
            </div>
          </Card>
        ) : schedulesQuery.error ? (
          <ErrorState
            title="Couldn't load schedules"
            error={normalizeError(schedulesQuery.error)}
            onRetry={() => void schedulesQuery.refetch()}
          />
        ) : schedules.length === 0 ? (
          <EmptyState
            icon={<CalendarClock aria-hidden="true" className="size-4" />}
            title="No schedules yet"
            description="Create a cron, interval or one-off schedule to put a task on the scheduler."
            action={
              <Link
                to="/schedules/new"
                className={buttonStyles({ variant: "primary", size: "sm" })}
              >
                <Plus aria-hidden="true" className="size-3.5" />
                New schedule
              </Link>
            }
            className="py-16"
          />
        ) : filtered.length === 0 ? (
          <EmptyState
            icon={<SearchX aria-hidden="true" className="size-4" />}
            title="No schedules match"
            description="Nothing matches these filters. Clear them to see every schedule."
            action={
              <Button variant="secondary" size="sm" onClick={clearFilters}>
                Clear filters
              </Button>
            }
            className="py-16"
          />
        ) : (
          <Card className="overflow-hidden">
            <Table>
              <TableHeader>
                <TableRow className="hover:bg-transparent">
                  <TableHead>Task</TableHead>
                  <TableHead className="hidden md:table-cell">Trigger</TableHead>
                  <TableHead className="hidden sm:table-cell">
                    Next fire
                  </TableHead>
                  <TableHead className="hidden sm:table-cell">State</TableHead>
                  <TableHead className="hidden lg:table-cell">
                    Last run
                  </TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {visible.map((schedule) => {
                  const trigger = describeTrigger(schedule.trigger);
                  const lastRun = latestRunBySchedule.get(schedule.id);
                  return (
                    <TableRow key={schedule.id}>
                      <TableCell className="max-w-[16rem]">
                        <Link
                          to={`/schedules/${encodeURIComponent(schedule.id)}`}
                          className="flex min-w-0 flex-col gap-0.5 rounded-sm"
                        >
                          <span className="truncate text-sm font-medium text-ink transition-colors hover:text-accent">
                            {schedule.task_name}
                          </span>
                          <span
                            className="truncate font-mono text-2xs text-subtle"
                            title={schedule.id}
                          >
                            {shortId(schedule.id, 12)}
                          </span>
                          <span className="truncate text-xs text-muted md:hidden">
                            {trigger.label}
                            {trigger.detail ? ` · ${trigger.detail}` : ""}
                          </span>
                        </Link>
                        <div className="mt-1.5 sm:hidden">
                          <ScheduleStateBadge schedule={schedule} />
                        </div>
                      </TableCell>
                      <TableCell className="hidden max-w-[18rem] md:table-cell">
                        <span className="block truncate text-sm text-ink">
                          {trigger.label}
                        </span>
                        {trigger.detail && (
                          <span
                            className="block truncate text-xs text-muted"
                            title={trigger.detail}
                          >
                            {trigger.detail}
                          </span>
                        )}
                      </TableCell>
                      <TableCell className="hidden whitespace-nowrap sm:table-cell">
                        {schedule.next_fire_at ? (
                          <span
                            className="text-sm text-ink"
                            title={formatDateTime(schedule.next_fire_at)}
                          >
                            {formatRelative(schedule.next_fire_at)}
                          </span>
                        ) : (
                          <span className="text-sm text-subtle">—</span>
                        )}
                        {!schedule.enabled && (
                          <span className="block text-xs text-subtle">
                            not firing
                          </span>
                        )}
                      </TableCell>
                      <TableCell className="hidden sm:table-cell">
                        <ScheduleStateBadge schedule={schedule} />
                      </TableCell>
                      <TableCell className="hidden lg:table-cell">
                        {lastRun ? (
                          <div className="flex flex-col items-start gap-0.5">
                            <RunStatusBadge status={lastRun.status} />
                            <span
                              className="text-xs text-subtle"
                              title={formatDateTime(
                                lastRun.started_at ?? lastRun.scheduled_for,
                              )}
                            >
                              {formatRelative(
                                lastRun.started_at ?? lastRun.scheduled_for,
                              )}
                            </span>
                          </div>
                        ) : schedule.stats?.last_fire_at ? (
                          <span className="text-xs text-subtle">
                            Last fire{" "}
                            {formatRelative(schedule.stats.last_fire_at)}
                          </span>
                        ) : (
                          <span className="text-sm text-subtle">Never</span>
                        )}
                      </TableCell>
                      <TableCell>
                        <ScheduleActions schedule={schedule} />
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>

            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line px-4 py-3">
              <p className="text-xs text-muted" data-numeric>
                {start + 1}–{Math.min(start + PAGE_SIZE, filtered.length)} of{" "}
                {filtered.length}
              </p>
              <div className="flex items-center gap-1.5">
                <Button
                  variant="secondary"
                  size="sm"
                  onClick={() => setPage(currentPage - 1)}
                  disabled={currentPage <= 1}
                >
                  <ChevronLeft aria-hidden="true" className="size-3.5" />
                  Previous
                </Button>
                <span className="min-w-16 text-center text-xs text-muted">
                  Page {currentPage} of {pageCount}
                </span>
                <Button
                  variant="secondary"
                  size="sm"
                  onClick={() => setPage(currentPage + 1)}
                  disabled={currentPage >= pageCount}
                >
                  Next
                  <ChevronRight aria-hidden="true" className="size-3.5" />
                </Button>
              </div>
            </div>
          </Card>
        )}
      </div>
    </div>
  );
}
