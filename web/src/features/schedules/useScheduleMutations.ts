import { useMutation, useQueryClient } from "@tanstack/react-query";

import { useToast } from "@/components/ui";
import { api, normalizeError } from "@/lib/api";
import { queryKeys } from "@/lib/queries";
import { shortId } from "@/lib/format";
import type { RunPage, Schedule, SchedulePage } from "@/types/api";
import {
  prependRunToPage,
  removeScheduleFromPage,
  updateScheduleInPage,
} from "@/features/schedules/cache";

/** Page size used by the schedule detail run history, shared with mutations. */
export const SCHEDULE_RUNS_LIMIT = 20;

interface ScheduleSnapshot {
  list?: SchedulePage;
  detail?: Schedule;
}

export interface ScheduleActions {
  setEnabled: (enabled: boolean) => void;
  runNow: () => void;
  remove: () => void;
  isToggling: boolean;
  isRunning: boolean;
  isDeleting: boolean;
}

/**
 * Lifecycle actions for one schedule with optimistic cache updates. Every
 * mutation snapshots the schedule list and detail first, restores them on
 * failure and reports the outcome through a toast.
 */
export function useScheduleActions(
  scheduleId: string,
  options: { onDeleted?: () => void } = {},
): ScheduleActions {
  const queryClient = useQueryClient();
  const { toast } = useToast();

  const apply = (updater: (schedule: Schedule) => Schedule) => {
    queryClient.setQueryData<SchedulePage>(
      queryKeys.schedules(),
      (current) => updateScheduleInPage(current, scheduleId, updater),
    );
    queryClient.setQueryData<Schedule>(
      queryKeys.schedule(scheduleId),
      (current) => (current ? updater(current) : current),
    );
  };

  const snapshot = (): ScheduleSnapshot => ({
    list: queryClient.getQueryData<SchedulePage>(queryKeys.schedules()),
    detail: queryClient.getQueryData<Schedule>(
      queryKeys.schedule(scheduleId),
    ),
  });

  const restore = (context?: ScheduleSnapshot) => {
    if (!context) return;
    if (context.list !== undefined) {
      queryClient.setQueryData(queryKeys.schedules(), context.list);
    }
    if (context.detail !== undefined) {
      queryClient.setQueryData(
        queryKeys.schedule(scheduleId),
        context.detail,
      );
    }
  };

  const invalidateSchedule = () => {
    void queryClient.invalidateQueries({ queryKey: queryKeys.schedules() });
    void queryClient.invalidateQueries({
      queryKey: queryKeys.schedule(scheduleId),
    });
    void queryClient.invalidateQueries({ queryKey: queryKeys.stats });
  };

  const toggle = useMutation({
    mutationFn: (enabled: boolean) =>
      enabled
        ? api.schedules.resume(scheduleId)
        : api.schedules.pause(scheduleId),
    onMutate: async (enabled) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.schedules() });
      await queryClient.cancelQueries({
        queryKey: queryKeys.schedule(scheduleId),
      });
      const context = snapshot();
      apply((schedule) => ({
        ...schedule,
        enabled,
        status: enabled ? "active" : "paused",
      }));
      return context;
    },
    onError: (error, _enabled, context) => {
      restore(context);
      toast({
        variant: "error",
        title: "Couldn't update the schedule",
        description: normalizeError(error).message,
      });
    },
    onSuccess: (schedule) => {
      apply(() => schedule);
      toast({
        title: schedule.enabled ? "Schedule resumed" : "Schedule paused",
        description: schedule.task_name,
      });
    },
    onSettled: invalidateSchedule,
  });

  const runNow = useMutation({
    mutationFn: () => api.schedules.runNow(scheduleId),
    onSuccess: (run) => {
      queryClient.setQueryData<RunPage>(
        queryKeys.runs({
          schedule_id: scheduleId,
          limit: SCHEDULE_RUNS_LIMIT,
        }),
        (current) => prependRunToPage(current, run, SCHEDULE_RUNS_LIMIT),
      );
      toast({
        title: "Run dispatched",
        description: `${run.task_name ?? "Task"} queued as ${shortId(run.id)}.`,
      });
      // Every run list may now be out of date: this schedule's history, the
      // schedules list's "Last run", the runs page and the dashboard.
      void queryClient.invalidateQueries({ queryKey: ["runs"] });
      void queryClient.invalidateQueries({ queryKey: queryKeys.stats });
      void queryClient.invalidateQueries({
        queryKey: queryKeys.schedule(scheduleId),
      });
    },
    onError: (error) => {
      toast({
        variant: "error",
        title: "Couldn't start a run",
        description: normalizeError(error).message,
      });
    },
  });

  const remove = useMutation({
    mutationFn: () => api.schedules.remove(scheduleId),
    onMutate: async () => {
      await queryClient.cancelQueries({ queryKey: queryKeys.schedules() });
      const context = snapshot();
      queryClient.setQueryData<SchedulePage>(
        queryKeys.schedules(),
        (current) => removeScheduleFromPage(current, scheduleId),
      );
      return context;
    },
    onError: (error, _void, context) => {
      restore(context);
      toast({
        variant: "error",
        title: "Couldn't delete the schedule",
        description: normalizeError(error).message,
      });
    },
    onSuccess: () => {
      toast({
        title: "Schedule deleted",
        description: "It will no longer fire.",
      });
      queryClient.removeQueries({ queryKey: queryKeys.schedule(scheduleId) });
      options.onDeleted?.();
    },
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.schedules() });
      void queryClient.invalidateQueries({ queryKey: queryKeys.stats });
    },
  });

  return {
    setEnabled: (enabled) => toggle.mutate(enabled),
    runNow: () => runNow.mutate(),
    remove: () => remove.mutate(),
    isToggling: toggle.isPending,
    isRunning: runNow.isPending,
    isDeleting: remove.isPending,
  };
}
