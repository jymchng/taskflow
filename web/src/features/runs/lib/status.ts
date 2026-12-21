import { formatDuration } from "@/lib/format";
import { toneForStatus, type Tone } from "@/lib/status";
import type { Run } from "@/types/api";

/**
 * States in which the scheduler may still change the run. This is the window
 * where polling is useful: queued/claimed work and anything executing.
 * Terminal states (and the pre-queue states a one-shot run can sit in) do not
 * poll, so a list settles instead of refreshing forever.
 */
export const ACTIVE_RUN_STATUSES = [
  "queued",
  "claimed",
  "running",
  "retrying",
] as const;

const ACTIVE = new Set<string>(ACTIVE_RUN_STATUSES);

export function isRunActive(status?: string | null): boolean {
  return Boolean(status && ACTIVE.has(status.toLowerCase()));
}

/** Every invocation state, in lifecycle order, for the status filter. */
export const RUN_STATUS_OPTIONS: ReadonlyArray<{ value: string; label: string }> =
  [
    { value: "pending", label: "Pending" },
    { value: "scheduled", label: "Scheduled" },
    { value: "queued", label: "Queued" },
    { value: "claimed", label: "Claimed" },
    { value: "running", label: "Running" },
    { value: "retrying", label: "Retrying" },
    { value: "succeeded", label: "Succeeded" },
    { value: "failed", label: "Failed" },
    { value: "timed_out", label: "Timed out" },
    { value: "cancelled", label: "Cancelled" },
  ];

const KNOWN_STATUSES = new Set(RUN_STATUS_OPTIONS.map((option) => option.value));

export function isKnownRunStatus(value: string): boolean {
  return KNOWN_STATUSES.has(value);
}

const EXTRA_TONES: Record<string, Tone> = {
  retrying: "warning",
  timed_out: "danger",
  claimed: "info",
};

/** Badge tone for a run status, reusing the console's shared status map. */
export function runStatusTone(status?: string | null): Tone {
  if (!status) return "neutral";
  return EXTRA_TONES[status.toLowerCase()] ?? toneForStatus(status);
}

/** Human title for the run: its task, never a fabricated schedule name. */
export function runTitle(run: Pick<Run, "task_name" | "schedule_name">): string {
  return run.task_name || run.schedule_name || "Unnamed task";
}

/**
 * The API folds errors into one string, sometimes with a traceback. Render
 * both kinds without inventing structure that isn't there.
 */
export function runErrorText(error: Run["error"]): string | null {
  if (!error) return null;
  const text =
    typeof error === "string"
      ? error
      : [error.code, error.message].filter(Boolean).join(": ");
  const trimmed = text.trim();
  return trimmed ? trimmed : null;
}

export function looksLikeTraceback(text: string): boolean {
  return /Traceback \(most recent call last\)|^\s+File ".*", line \d+/m.test(
    text,
  );
}

/**
 * Duration for a run: the recorded value when present, otherwise elapsed time
 * for a run that is still active. Never invents a number for a run that has
 * not started.
 */
export function runDurationLabel(run: Run, now: number = Date.now()): string {
  if (run.duration_ms !== null && run.duration_ms !== undefined) {
    return formatDuration(run.duration_ms);
  }
  if (isRunActive(run.status) && run.started_at) {
    const started = new Date(run.started_at).getTime();
    if (!Number.isNaN(started)) return formatDuration(Math.max(0, now - started));
  }
  return "—";
}

/** Case-insensitive text match used by the client-side text filter. */
export function runMatchesText(run: Run, needle: string): boolean {
  const query = needle.trim().toLowerCase();
  if (!query) return true;
  return [run.id, run.schedule_id, run.task_name, run.schedule_name, run.status]
    .filter((value): value is string => Boolean(value))
    .some((value) => value.toLowerCase().includes(query));
}
