import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Pencil, Save } from "lucide-react";
import { useLayoutEffect, useMemo, useRef, useState } from "react";

import { ErrorState } from "@/components/common/ErrorState";
import {
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Input,
  Spinner,
  useToast,
} from "@/components/ui";
import { api, normalizeError } from "@/lib/api";
import { useKeepDraft, useKeptDraft } from "@/lib/kept-draft";
import { queryKeys } from "@/lib/queries";
import type {
  ApiErrorShape,
  Schedule,
  SchedulePage,
  ScheduleUpdate,
} from "@/types/api";
import { updateScheduleInPage } from "@/features/schedules/cache";
import { Fact } from "@/features/schedules/Fact";
import { TriggerEditor } from "@/features/schedules/TriggerEditor";
import { focusFirstInvalid } from "@/features/schedules/focus";
import { useDirtyGuard } from "@/features/schedules/useDirtyGuard";
import {
  describeTrigger,
  draftFromTrigger,
  draftToTrigger,
  isSupportedTrigger,
  type TriggerDraft,
  type TriggerErrors,
} from "@/features/schedules/trigger";

/**
 * Trigger/queue/description editor for an existing schedule. The admin API
 * fixes the task, args and kwargs at creation, so they are not offered here.
 */
export function ScheduleSettingsForm({ schedule }: { schedule: Schedule }) {
  const queryClient = useQueryClient();
  const { toast } = useToast();
  const supported = isSupportedTrigger(schedule.trigger);
  const triggerSummary = describeTrigger(schedule.trigger);

  const baseline = useMemo(
    () => ({
      trigger: draftFromTrigger(schedule.trigger),
      queue: schedule.queue ?? "",
      description: schedule.description ?? "",
    }),
    [schedule],
  );

  const draftKey = `schedule:${schedule.id}`;
  const kept = useKeptDraft<typeof baseline>(draftKey);
  const start = kept ?? baseline;
  const [editing, setEditing] = useState(kept !== undefined);
  const [triggerDraft, setTriggerDraft] = useState<TriggerDraft>(start.trigger);
  const [queue, setQueue] = useState(start.queue);
  const [description, setDescription] = useState(start.description);
  const [triggerErrors, setTriggerErrors] = useState<TriggerErrors>();
  const [formError, setFormError] = useState<ApiErrorShape | null>(null);
  const [showSummary, setShowSummary] = useState(false);

  const queueInvalid = editing && queue.trim() === "" && baseline.queue !== "";
  const dirty =
    editing &&
    (queue !== baseline.queue ||
      description !== baseline.description ||
      (supported &&
        JSON.stringify(triggerDraft) !== JSON.stringify(baseline.trigger)));

  const { confirmDiscard } = useDirtyGuard(dirty);
  useKeepDraft(draftKey, { trigger: triggerDraft, queue, description }, dirty);

  // Edit, Cancel and Save unmount with the view they belong to. Hand focus to
  // its replacement, unless the user has already moved on. Synchronous, so it
  // comes before the shell's fallback to the page heading.
  const cardRef = useRef<HTMLDivElement>(null);
  const wasEditing = useRef(editing);
  useLayoutEffect(() => {
    if (wasEditing.current === editing) return;
    wasEditing.current = editing;
    if (document.activeElement !== document.body) return;
    cardRef.current
      ?.querySelector<HTMLElement>(
        editing ? "input:checked, input:not([type=radio])" : "button",
      )
      ?.focus();
  }, [editing]);

  const startEditing = () => {
    setTriggerDraft(baseline.trigger);
    setQueue(baseline.queue);
    setDescription(baseline.description);
    setTriggerErrors(undefined);
    setFormError(null);
    setShowSummary(false);
    setEditing(true);
  };

  const cancelEditing = () => {
    if (!confirmDiscard()) return;
    setEditing(false);
    setTriggerErrors(undefined);
    setFormError(null);
    setShowSummary(false);
  };

  const update = useMutation({
    mutationFn: (input: ScheduleUpdate) =>
      api.schedules.update(schedule.id, input),
    onSuccess: (updated) => {
      queryClient.setQueryData(queryKeys.schedule(schedule.id), updated);
      queryClient.setQueryData<SchedulePage>(
        queryKeys.schedules(),
        (current) =>
          updateScheduleInPage(current, updated.id, () => updated),
      );
      void queryClient.invalidateQueries({ queryKey: queryKeys.stats });
      toast({
        variant: "success",
        title: "Schedule updated",
        description: "The scheduler has the new settings.",
      });
      setEditing(false);
      setShowSummary(false);
    },
    onError: (error) => setFormError(normalizeError(error)),
  });

  const save = () => {
    const payload: ScheduleUpdate = {};
    let nextTriggerErrors: TriggerErrors | undefined;

    if (
      supported &&
      JSON.stringify(triggerDraft) !== JSON.stringify(baseline.trigger)
    ) {
      const result = draftToTrigger(triggerDraft);
      if (!result.trigger) {
        nextTriggerErrors = result.errors;
      } else {
        payload.trigger = result.trigger;
      }
    }

    const nextQueue = queue.trim();
    if (nextQueue !== baseline.queue && nextQueue) payload.queue = nextQueue;

    const nextDescription = description.trim();
    if (nextDescription !== baseline.description) {
      payload.description = nextDescription || null;
    }

    setTriggerErrors(nextTriggerErrors);
    if (nextTriggerErrors || queueInvalid) {
      setShowSummary(true);
      focusFirstInvalid();
      return;
    }

    if (Object.keys(payload).length === 0) {
      setEditing(false);
      return;
    }

    setFormError(null);
    update.mutate(payload);
  };

  return (
    <Card ref={cardRef}>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle as="h2">Trigger &amp; settings</CardTitle>
          <CardDescription>
            What makes this schedule fire and where it runs.
          </CardDescription>
        </div>
        {!editing && (
          <Button variant="secondary" size="sm" onClick={startEditing}>
            <Pencil aria-hidden="true" className="size-3.5" />
            Edit
          </Button>
        )}
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {!editing ? (
          <dl className="flex flex-col">
            <Fact label="Trigger">
              <span className="font-medium">{triggerSummary.label}</span>
              {triggerSummary.detail && (
                <span className="block text-muted">{triggerSummary.detail}</span>
              )}
            </Fact>
            <Fact label="Queue" mono>
              {schedule.queue || "default"}
            </Fact>
            <Fact label="Description">
              {schedule.description || (
                <span className="text-subtle">No description</span>
              )}
            </Fact>
          </dl>
        ) : (
          <>
            {formError && (
              <ErrorState
                compact
                takeFocus
                title="Couldn't update the schedule"
                error={formError}
              />
            )}
            {showSummary && (
              <p
                role="alert"
                className="rounded-md border border-danger/25 bg-danger-soft px-3 py-2 text-sm text-danger"
              >
                Fix the highlighted fields and try again.
              </p>
            )}

            {supported ? (
              <TriggerEditor
                idPrefix="edit-trigger"
                value={triggerDraft}
                onChange={(draft) => {
                  setTriggerDraft(draft);
                  setTriggerErrors(undefined);
                }}
                errors={triggerErrors}
              />
            ) : (
              <div className="flex flex-col gap-2">
                <p className="text-sm text-muted">
                  This trigger kind isn&apos;t editable in the console yet.
                  Queue and description can still be changed.
                </p>
                <pre className="overflow-x-auto rounded-md border border-line bg-surface-2 p-3 font-mono text-xs text-ink">
                  {JSON.stringify(schedule.trigger, null, 2)}
                </pre>
              </div>
            )}

            <div className="grid gap-3 sm:grid-cols-2">
              <Input
                id="edit-schedule-queue"
                label="Queue"
                value={queue}
                onChange={(event) => setQueue(event.target.value)}
                error={
                  queueInvalid
                    ? "Enter a queue, or cancel to keep the current one."
                    : undefined
                }
                hint="The backend keeps the current queue when this is empty."
                autoComplete="off"
              />
              <Input
                id="edit-schedule-description"
                label="Description"
                value={description}
                onChange={(event) => setDescription(event.target.value)}
                hint="Leave empty to clear it."
                autoComplete="off"
              />
            </div>

            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-3">
              <p className="text-xs text-subtle">
                {dirty ? "Unsaved changes" : "No changes"}
              </p>
              <div className="flex items-center gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  onClick={cancelEditing}
                  disabled={update.isPending}
                >
                  Cancel
                </Button>
                <Button
                  size="sm"
                  onClick={save}
                  disabled={update.isPending || !dirty}
                >
                  {update.isPending ? (
                    <Spinner size="sm" />
                  ) : (
                    <Save aria-hidden="true" className="size-3.5" />
                  )}
                  Save changes
                </Button>
              </div>
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
