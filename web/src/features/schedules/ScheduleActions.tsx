import { Pause, Play, Trash2, Zap } from "lucide-react";
import { useState } from "react";

import {
  Button,
  Dialog,
  Spinner,
} from "@/components/ui";
import { shortId } from "@/lib/format";
import type { Schedule } from "@/types/api";
import { useScheduleActions } from "@/features/schedules/useScheduleMutations";

export interface ScheduleActionsProps {
  schedule: Schedule;
  onDeleted?: () => void;
  /** `icons` fits table rows; `buttons` shows labels for the detail header. */
  presentation?: "icons" | "buttons";
}

/** Pause/resume, run-now and delete for one schedule, with a delete confirm. */
export function ScheduleActions({
  schedule,
  onDeleted,
  presentation = "icons",
}: ScheduleActionsProps) {
  const actions = useScheduleActions(schedule.id, { onDeleted });
  const [confirmOpen, setConfirmOpen] = useState(false);
  const iconOnly = presentation === "icons";
  const enabled = schedule.enabled;

  return (
    <>
      <div className="flex flex-wrap items-center justify-end gap-1">
        <Button
          variant="ghost"
          size={iconOnly ? "icon" : "sm"}
          onClick={() => actions.runNow()}
          disabled={actions.isRunning}
          aria-label="Run now"
          title="Run now"
        >
          {actions.isRunning ? (
            <Spinner size="sm" />
          ) : (
            <Zap aria-hidden="true" className="size-4" />
          )}
          {!iconOnly && "Run now"}
        </Button>
        <Button
          variant="ghost"
          size={iconOnly ? "icon" : "sm"}
          onClick={() => actions.setEnabled(!enabled)}
          disabled={actions.isToggling}
          aria-label={enabled ? "Pause schedule" : "Resume schedule"}
          title={enabled ? "Pause schedule" : "Resume schedule"}
        >
          {actions.isToggling ? (
            <Spinner size="sm" />
          ) : enabled ? (
            <Pause aria-hidden="true" className="size-4" />
          ) : (
            <Play aria-hidden="true" className="size-4" />
          )}
          {!iconOnly && (enabled ? "Pause" : "Resume")}
        </Button>
        <Button
          variant="ghost"
          size={iconOnly ? "icon" : "sm"}
          onClick={() => setConfirmOpen(true)}
          disabled={actions.isDeleting}
          aria-label="Delete schedule"
          title="Delete schedule"
          className="text-danger hover:bg-danger-soft hover:text-danger"
        >
          {actions.isDeleting ? (
            <Spinner size="sm" />
          ) : (
            <Trash2 aria-hidden="true" className="size-4" />
          )}
          {!iconOnly && "Delete"}
        </Button>
      </div>

      <Dialog
        open={confirmOpen}
        onOpenChange={setConfirmOpen}
        title="Delete schedule?"
        description={`${schedule.task_name} (${shortId(schedule.id, 12)}) will stop firing. This can't be undone.`}
        footer={
          <>
            <Button
              variant="secondary"
              size="sm"
              onClick={() => setConfirmOpen(false)}
            >
              Cancel
            </Button>
            <Button
              variant="danger"
              size="sm"
              onClick={() => {
                setConfirmOpen(false);
                actions.remove();
              }}
            >
              <Trash2 aria-hidden="true" className="size-3.5" />
              Delete schedule
            </Button>
          </>
        }
      >
        <p className="text-sm text-muted">
          Recorded runs stay in the run history. Only the schedule itself is
          removed.
        </p>
      </Dialog>
    </>
  );
}
