import { Ban, RefreshCw } from "lucide-react";

import { ArgumentsNotice } from "@/components/common/ArgumentsNotice";
import { ErrorState } from "@/components/common/ErrorState";
import {
  Button,
  Dialog,
  Skeleton,
  Spinner,
} from "@/components/ui";
import { CopyButton } from "@/features/runs/components/CopyButton";
import { Meta } from "@/features/runs/components/Meta";
import { RunErrorCard } from "@/features/runs/components/RunErrorCard";
import { Timestamp } from "@/features/runs/components/Timestamp";
import { useNow } from "@/features/runs/hooks/use-now";
import {
  cancelledBeforeStart,
  finishedFallback,
  isSubmissionActive,
  isSubmissionCancellable,
  submissionDurationLabel,
} from "@/features/submissions/lib/status";
import { useSubmissionQuery } from "@/features/submissions/queries";
import { SubmissionStatusBadge } from "@/features/submissions/SubmissionStatusBadge";
import { normalizeError } from "@/lib/api";
import { formatDateTime } from "@/lib/format";
import type { Submission } from "@/types/api";

function resultText(result: unknown): string | null {
  if (result === null || result === undefined) return null;
  if (typeof result === "string") return result;
  try {
    return JSON.stringify(result, null, 2);
  } catch {
    return String(result);
  }
}

export interface SubmissionDetailDialogProps {
  /** Submission to show; null keeps the dialog closed. */
  submissionId: string | null;
  onOpenChange: (id: string | null) => void;
  /** Ask the page to open the cancel confirmation for this submission. */
  onRequestCancel: (submission: Submission) => void;
}

/** One submission's status, result/error and timestamps from the API. */
export function SubmissionDetailDialog({
  submissionId,
  onOpenChange,
  onRequestCancel,
}: SubmissionDetailDialogProps) {
  const now = useNow();
  const query = useSubmissionQuery(submissionId);
  const submission = query.data;
  const error = query.error ? normalizeError(query.error) : null;
  const notFound = error?.code === "submission_not_found";
  const active = isSubmissionActive(submission?.status);
  const result = resultText(submission?.result);

  return (
    <Dialog
      open={Boolean(submissionId)}
      onOpenChange={(open) => {
        if (!open) onOpenChange(null);
      }}
      title="Submission detail"
      description={
        submission
          ? `${submission.task_name} · ${submission.status}`
          : "Status, result and timing for one submission."
      }
      className="max-w-2xl"
      footer={
        <>
          <Button variant="secondary" onClick={() => onOpenChange(null)}>
            Close
          </Button>
          {submission && isSubmissionCancellable(submission.status) && (
            <Button
              variant="danger"
              onClick={() => onRequestCancel(submission)}
            >
              <Ban aria-hidden="true" className="size-4" />
              Cancel submission
            </Button>
          )}
        </>
      }
    >
      {query.isLoading ? (
        <div className="flex flex-col gap-3">
          <Skeleton className="h-6 w-2/3" />
          <Skeleton className="h-24 w-full" />
          <Skeleton className="h-16 w-full" />
        </div>
      ) : error ? (
        <ErrorState
          error={error}
          title={notFound ? "Submission not found" : "Couldn't load this submission"}
          onRetry={notFound ? undefined : () => void query.refetch()}
        />
      ) : submission ? (
        <div className="flex flex-col gap-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <SubmissionStatusBadge status={submission.status} />
            <div className="flex items-center gap-2">
              {active && (
                <span className="text-xs text-subtle">Live · updates every 5 s</span>
              )}
              <Button
                variant="ghost"
                size="sm"
                onClick={() => void query.refetch()}
                disabled={query.isFetching}
              >
                {query.isFetching ? (
                  <Spinner size="sm" />
                ) : (
                  <RefreshCw aria-hidden="true" className="size-3.5" />
                )}
                Refresh
              </Button>
            </div>
          </div>

          <div className="flex flex-col gap-2 rounded-md bg-surface-2/60 px-3 py-2">
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              <span className="text-xs text-subtle">Submission</span>
              <code className="min-w-0 break-all font-mono text-xs text-ink">
                {submission.id}
              </code>
              <CopyButton value={submission.id} label="Submission ID" />
            </div>
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              <span className="text-xs text-subtle">Invocation</span>
              <code className="min-w-0 break-all font-mono text-xs text-muted">
                {submission.invocation_id}
              </code>
              <CopyButton value={submission.invocation_id} label="Invocation ID" />
            </div>
          </div>

          <dl className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
            <Meta label="Task">{submission.task_name || "Unnamed task"}</Meta>
            <Meta label="Queue">
              <span className="font-mono text-xs">
                {submission.queue || "default"}
              </span>
            </Meta>
            <Meta label="Priority">
              <span data-numeric>{submission.priority}</span>
            </Meta>
            <Meta label="Attempts">
              <span data-numeric>{submission.attempts}</span>
              {submission.attempts > 1 && (
                <span className="text-xs text-muted"> · retried</span>
              )}
            </Meta>
            <Meta label="Submitted">
              <Timestamp value={submission.submitted_at} now={now} />
            </Meta>
            <Meta label="Scheduled">
              <Timestamp value={submission.scheduled_at} now={now} />
            </Meta>
            <Meta label="Started">
              <Timestamp
                value={submission.started_at}
                now={now}
                fallback="Not started"
              />
            </Meta>
            <Meta label="Finished">
              <Timestamp
                value={submission.finished_at}
                now={now}
                fallback={active ? "In progress" : finishedFallback(submission)}
              />
            </Meta>
            <Meta label="Duration">
              <span data-numeric>{submissionDurationLabel(submission, now)}</span>
            </Meta>
          </dl>

          <ArgumentsNotice
            reason={submission.arguments_error}
            record="submission"
            id={submission.id}
            status={submission.status}
          />
          <RunErrorCard error={submission.error} />

          {result !== null ? (
            <section aria-labelledby="submission-result" className="flex flex-col gap-1.5">
              <div className="flex items-center justify-between gap-2">
                <h3 id="submission-result" className="text-sm font-medium text-ink">
                  Result
                </h3>
                <CopyButton value={result} label="Result" iconOnly={false} />
              </div>
              <pre
                tabIndex={0}
                role="region"
                aria-label="Submission result"
                className="max-h-80 overflow-auto whitespace-pre-wrap break-words rounded-md bg-surface-2 p-3 font-mono text-xs leading-relaxed text-ink"
              >
                {result}
              </pre>
            </section>
          ) : (
            !submission.error &&
            !active && (
              <p className="text-sm text-muted">
                {cancelledBeforeStart(submission)
                  ? "Cancelled before it started, so there is no result."
                  : submission.finished_at
                    ? `No result was recorded · finished ${formatDateTime(submission.finished_at)}.`
                    : "No result was recorded."}
              </p>
            )
          )}
        </div>
      ) : null}
    </Dialog>
  );
}
