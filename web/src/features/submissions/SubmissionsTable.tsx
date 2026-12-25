import { Ban, ChevronRight } from "lucide-react";

import {
  Button,
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui";
import {
  finishedFallback,
  isSubmissionCancellable,
  submissionDurationLabel,
} from "@/features/submissions/lib/status";
import { SubmissionStatusBadge } from "@/features/submissions/SubmissionStatusBadge";
import { formatDateTime, formatRelative, shortId } from "@/lib/format";
import type { Submission } from "@/types/api";

export interface SubmissionsTableProps {
  submissions: Submission[];
  /** Shared clock so relative times stay fresh between polls. */
  now: number;
  onView: (id: string) => void;
  onRequestCancel: (submission: Submission) => void;
}

/** Dense submission history: the task, state, timing and row actions. */
export function SubmissionsTable({
  submissions,
  now,
  onView,
  onRequestCancel,
}: SubmissionsTableProps) {
  return (
    <Table>
      <TableCaption className="sr-only">
        Recent submissions, newest first. Each row can open its details or
        cancel a pending invocation.
      </TableCaption>
      <TableHeader>
        <TableRow className="hover:bg-transparent">
          <TableHead>Submission</TableHead>
          <TableHead>Status</TableHead>
          <TableHead>Submitted</TableHead>
          <TableHead className="hidden md:table-cell">Finished</TableHead>
          <TableHead className="hidden text-right sm:table-cell">
            Duration
          </TableHead>
          <TableHead className="w-24 text-right">
            <span className="sr-only">Actions</span>
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {submissions.map((submission) => {
          const cancellable = isSubmissionCancellable(submission.status);
          return (
            <TableRow key={submission.id}>
              <TableCell className="w-full min-w-0 sm:max-w-[20rem]">
                <button
                  type="button"
                  onClick={() => onView(submission.id)}
                  className="group flex min-w-0 flex-col gap-0.5 rounded-sm text-left"
                >
                  <span className="truncate text-sm font-medium text-ink transition-colors group-hover:text-accent">
                    {submission.task_name || "Unnamed task"}
                  </span>
                  <span className="truncate font-mono text-2xs text-subtle">
                    {shortId(submission.id, 14)}
                  </span>
                </button>
              </TableCell>
              <TableCell>
                <SubmissionStatusBadge status={submission.status} />
              </TableCell>
              <TableCell className="whitespace-nowrap">
                <span
                  className="text-sm text-ink"
                  title={formatDateTime(submission.submitted_at)}
                >
                  {formatRelative(submission.submitted_at, now)}
                </span>
              </TableCell>
              <TableCell className="hidden whitespace-nowrap md:table-cell">
                {submission.finished_at ? (
                  <span
                    className="text-sm text-ink"
                    title={formatDateTime(submission.finished_at)}
                  >
                    {formatRelative(submission.finished_at, now)}
                  </span>
                ) : (
                  <span className="text-xs text-subtle">
                    {finishedFallback(submission)}
                  </span>
                )}
              </TableCell>
              <TableCell
                className="hidden whitespace-nowrap text-right text-sm text-muted sm:table-cell"
                data-numeric
              >
                {submissionDurationLabel(submission, now)}
              </TableCell>
              <TableCell>
                <div className="flex items-center justify-end gap-1">
                  <Button
                    variant="ghost"
                    size="sm"
                    onClick={() => onView(submission.id)}
                    aria-label={`View submission ${shortId(submission.id, 12)}`}
                  >
                    <ChevronRight aria-hidden="true" className="size-4" />
                  </Button>
                  <Button
                    variant="ghost"
                    size="sm"
                    onClick={() => {
                      if (cancellable) onRequestCancel(submission);
                    }}
                    // Not `disabled`: focus returns here after cancelling.
                    aria-disabled={!cancellable}
                    aria-label={`Cancel submission ${shortId(submission.id, 12)}`}
                    title={
                      cancellable
                        ? "Cancel this submission"
                        : "Already finished; nothing to cancel"
                    }
                  >
                    <Ban aria-hidden="true" className="size-4" />
                  </Button>
                </div>
              </TableCell>
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}
