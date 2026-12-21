export type Tone = "neutral" | "accent" | "success" | "warning" | "danger" | "info";

/** Background class for a status dot matching a tone. */
export const TONE_DOT: Record<Tone, string> = {
  neutral: "bg-subtle",
  accent: "bg-accent",
  success: "bg-success",
  warning: "bg-warning",
  danger: "bg-danger",
  info: "bg-info",
};

const STATUS_TONES: Record<string, Tone> = {
  active: "success",
  enabled: "success",
  running: "info",
  queued: "warning",
  paused: "warning",
  pending: "warning",
  succeeded: "success",
  success: "success",
  completed: "success",
  failed: "danger",
  error: "danger",
  cancelled: "neutral",
  disabled: "neutral",
  expired: "neutral",
  deleted: "neutral",
  healthy: "success",
  ok: "success",
  degraded: "warning",
  unhealthy: "danger",
  down: "danger",
};

/** Map a backend status string onto a badge tone without inventing states. */
export function toneForStatus(status?: string | null): Tone {
  if (!status) return "neutral";
  return STATUS_TONES[status.toLowerCase()] ?? "neutral";
}

/** Title-case a raw status for display ("run-now" stays readable). */
export function statusLabel(status?: string | null): string {
  if (!status) return "Unknown";
  return status
    .replace(/[_-]+/g, " ")
    .replace(/\b\w/g, (character) => character.toUpperCase());
}
