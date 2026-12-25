import { Ban } from "lucide-react";

import { Button, Dialog, Spinner } from "@/components/ui";
import { SubmissionStatusBadge } from "@/features/submissions/SubmissionStatusBadge";
import { useCancelSubmission } from "@/features/submissions/useSubmissionMutations";
import { shortId } from "@/lib/format";
import type { Submission } from "@/types/api";

export interface CancelSubmissionDialogProps {
  /** Submission awaiting confirmation; null keeps the dialog closed. */
  submission: Submission | null;
  onOpenChange: (submission: Submission | null) => void;
}

/**
 * Confirmation for cancelling a submission. The optimistic status flip lives
 * in the mutation; this dialog only decides whether to send the request.
 */
export function CancelSubmissionDialog({
  submission,
  onOpenChange,
}: CancelSubmissionDialogProps) {
  const cancel = useCancelSubmission();

  return (
    <Dialog
      open={Boolean(submission)}
      onOpenChange={(open) => {
        if (!open && !cancel.isPending) onOpenChange(null);
      }}
      title="Cancel this submission?"
      description="The invocation is cancelled if it has not started yet. A running task is asked to stop, which only works in the process that runs it."
      footer={
        <>
          <Button
            variant="secondary"
            onClick={() => onOpenChange(null)}
            disabled={cancel.isPending}
          >
            Keep it
          </Button>
          <Button
            variant="danger"
            disabled={cancel.isPending}
            onClick={() => {
              if (!submission) return;
              cancel.mutate(submission, {
                onSettled: () => onOpenChange(null),
              });
            }}
          >
            {cancel.isPending ? (
              <Spinner size="sm" />
            ) : (
              <Ban aria-hidden="true" className="size-4" />
            )}
            Cancel submission
          </Button>
        </>
      }
    >
      {submission && (
        <dl className="flex flex-col gap-2 text-sm">
          <div className="flex items-center justify-between gap-3">
            <dt className="text-muted">Task</dt>
            <dd className="min-w-0 truncate font-medium text-ink">
              {submission.task_name}
            </dd>
          </div>
          <div className="flex items-center justify-between gap-3">
            <dt className="text-muted">Submission</dt>
            <dd className="font-mono text-xs text-ink">
              {shortId(submission.id, 20)}
            </dd>
          </div>
          <div className="flex items-center justify-between gap-3">
            <dt className="text-muted">Status</dt>
            <dd>
              <SubmissionStatusBadge status={submission.status} />
            </dd>
          </div>
        </dl>
      )}
    </Dialog>
  );
}
