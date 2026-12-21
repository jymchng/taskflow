import type { Trigger } from "@/types/api";

const dateTime = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

const timeOnly = new Intl.DateTimeFormat(undefined, { timeStyle: "short" });

const relative = new Intl.RelativeTimeFormat(undefined, { numeric: "auto" });

export function formatDateTime(value?: string | null): string {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : dateTime.format(date);
}

export function formatTime(value?: string | null): string {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : timeOnly.format(date);
}

const RELATIVE_UNITS: Array<[Intl.RelativeTimeFormatUnit, number]> = [
  ["year", 1000 * 60 * 60 * 24 * 365],
  ["month", 1000 * 60 * 60 * 24 * 30],
  ["day", 1000 * 60 * 60 * 24],
  ["hour", 1000 * 60 * 60],
  ["minute", 1000 * 60],
  ["second", 1000],
];

/** "in 4 min", "2 h ago" - based on the browser clock, not the server's. */
export function formatRelative(
  value?: string | null,
  now: number = Date.now(),
): string {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "—";
  const delta = date.getTime() - now;
  const absolute = Math.abs(delta);
  for (const [unit, size] of RELATIVE_UNITS) {
    if (absolute >= size || unit === "second") {
      return relative.format(Math.round(delta / size), unit);
    }
  }
  return relative.format(0, "second");
}

export function formatDuration(ms?: number | null): string {
  if (ms === null || ms === undefined || Number.isNaN(ms)) return "—";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const seconds = ms / 1000;
  if (seconds < 60) return `${seconds.toFixed(seconds < 10 ? 1 : 0)} s`;
  const minutes = Math.floor(seconds / 60);
  const rest = Math.round(seconds % 60);
  if (minutes < 60) return `${minutes}m ${rest}s`;
  const hours = Math.floor(minutes / 60);
  return `${hours}h ${minutes % 60}m`;
}

const number = new Intl.NumberFormat();

export function formatNumber(value?: number | null): string {
  return typeof value === "number" && Number.isFinite(value)
    ? number.format(value)
    : "—";
}

export function pluralize(
  count: number,
  singular: string,
  plural = `${singular}s`,
): string {
  return count === 1 ? singular : plural;
}

export function humanizeSeconds(seconds: number): string {
  if (seconds % 3600 === 0) return `${seconds / 3600} h`;
  if (seconds % 60 === 0) return `${seconds / 60} min`;
  return `${seconds} s`;
}

/** Short, prose label for a trigger. */
export function triggerLabel(trigger?: Trigger | null): string {
  if (!trigger) return "No trigger";
  switch (trigger.kind) {
    case "cron":
      return `Cron ${trigger.expr}`;
    case "interval":
      return `Every ${humanizeSeconds(trigger.seconds)}`;
    case "once":
      return `Once · ${formatDateTime(trigger.run_at)}`;
    default:
      return "Unknown trigger";
  }
}

/** Secondary trigger detail (timezone, exact time) for a title or caption. */
export function triggerDetail(trigger?: Trigger | null): string | null {
  if (!trigger) return null;
  switch (trigger.kind) {
    case "cron":
      return trigger.timezone;
    case "interval":
      return `${trigger.seconds}s interval`;
    case "once":
      return formatDateTime(trigger.run_at);
    default:
      return null;
  }
}

export function shortId(id?: string | null, length = 8): string {
  if (!id) return "—";
  return id.length <= length ? id : id.slice(0, length);
}
