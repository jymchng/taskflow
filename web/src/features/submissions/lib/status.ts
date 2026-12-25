import { isRunActive, RUN_STATUS_OPTIONS, runStatusTone } from "@/features/runs/lib/status";
import type { Submission } from "@/types/api";
import { formatDuration } from "@/lib/format";

/**
 * A submission reports the same invocation states as a run. The shared run
 * helpers already map them to labels and badge tones; this module adds the
 * submission-specific reading: which states are terminal and how long an
 * invocation took.
 */

/** Statuses after which the invocation can no longer change. */
export const TERMINAL_SUBMISSION_STATUSES = [
  "succeeded",
  "failed",
  "cancelled",
  "timed_out",
] as const;

const TERMINAL = new Set<string>(TERMINAL_SUBMISSION_STATUSES);

export function isSubmissionTerminal(status?: string | null): boolean {
  return Boolean(status && TERMINAL.has(status.toLowerCase()));
}

/**
 * Whether the scheduler may still move this submission. Includes the
 * pre-queue states (`pending`, `scheduled`) that a run list does not poll.
 */
export function isSubmissionActive(status?: string | null): boolean {
  if (!status) return false;
  if (isSubmissionTerminal(status)) return false;
  return isRunActive(status) || ["pending", "scheduled"].includes(status.toLowerCase());
}

/** Status filter options, in lifecycle order. */
export const SUBMISSION_STATUS_OPTIONS = RUN_STATUS_OPTIONS;

export function submissionStatusTone(status?: string | null) {
  return runStatusTone(status);
}

/**
 * Wall-clock duration: recorded timestamps first, elapsed time for an active
 * invocation, and an em dash when nothing has started.
 */
export function submissionDurationLabel(
  submission: Submission,
  now: number = Date.now(),
): string {
  const start = submission.started_at ?? submission.submitted_at;
  if (submission.finished_at && start) {
    const elapsed =
      new Date(submission.finished_at).getTime() - new Date(start).getTime();
    if (!Number.isNaN(elapsed)) return formatDuration(Math.max(0, elapsed));
  }
  if (isSubmissionActive(submission.status) && start) {
    const started = new Date(start).getTime();
    if (!Number.isNaN(started)) return formatDuration(Math.max(0, now - started));
  }
  return "—";
}

/** Cancelled while it was still waiting, so it has no run and no result. */
export function cancelledBeforeStart(submission: Submission): boolean {
  return submission.status === "cancelled" && !submission.started_at;
}

/** What to show instead of a finish time that is not recorded. */
export function finishedFallback(submission: Submission): string {
  if (cancelledBeforeStart(submission)) return "Never started";
  return isSubmissionTerminal(submission.status) ? "Not recorded" : "Not finished";
}

/** Cancelling is offered until the invocation is terminal. */
export function isSubmissionCancellable(status?: string | null): boolean {
  return Boolean(status) && !isSubmissionTerminal(status);
}
