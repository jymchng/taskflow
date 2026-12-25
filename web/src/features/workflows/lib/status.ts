import { toneForStatus, type Tone } from "@/lib/status";

/** Execution states accepted by `GET /api/workflows?status=`. */
export const WORKFLOW_STATUSES = [
  "running",
  "suspended",
  "compensating",
  "completed",
  "failed",
  "cancelled",
  "compensated",
] as const;

export function isKnownWorkflowStatus(value: string): boolean {
  return (WORKFLOW_STATUSES as readonly string[]).includes(value);
}

/**
 * States in which the scheduler is moving the workflow by itself, so polling
 * is useful. A suspended workflow waits for an outside event and can sit there
 * indefinitely, so it does not poll.
 */
export function isWorkflowActive(status?: string | null): boolean {
  return status === "running" || status === "compensating";
}

const EXTRA_TONES: Record<string, Tone> = {
  suspended: "warning",
  waiting: "warning",
  compensating: "warning",
  compensation_failed: "danger",
};

/** Badge tone for a workflow, step or compensation status. */
export function workflowStatusTone(status?: string | null): Tone {
  if (!status) return "neutral";
  return EXTRA_TONES[status] ?? toneForStatus(status);
}
