import { formatDateTime, humanizeSeconds } from "@/lib/format";
import { statusLabel } from "@/lib/status";
import type { Trigger } from "@/types/api";

export type TriggerKind = "cron" | "interval" | "once";
export type IntervalUnit = "seconds" | "minutes" | "hours";

/**
 * Editor-local trigger state. Unlike `Trigger` it keeps the interval amount as
 * the string the user typed (so an empty field stays empty) and a once time as
 * a `datetime-local` value in the browser's timezone. `fixedRate` has no control
 * in the editor; it carries an existing schedule's mode through an edit, because
 * the API reads a missing `fixed_rate` as true.
 */
export type TriggerDraft =
  | { kind: "cron"; expr: string; timezone: string }
  | {
      kind: "interval";
      amount: string;
      unit: IntervalUnit;
      fixedRate?: boolean;
    }
  | { kind: "once"; runAt: string };

export interface TriggerErrors {
  expr?: string;
  timezone?: string;
  interval?: string;
  runAt?: string;
}

export const TRIGGER_KINDS: Array<{
  value: TriggerKind;
  label: string;
  short: string;
}> = [
  { value: "cron", label: "Cron", short: "Calendar pattern" },
  { value: "interval", label: "Interval", short: "Fixed span" },
  { value: "once", label: "Once", short: "Single run" },
];

export const CRON_PRESETS: Array<{ label: string; expr: string }> = [
  { label: "Every 5 min", expr: "*/5 * * * *" },
  { label: "Every 15 min", expr: "*/15 * * * *" },
  { label: "Hourly", expr: "0 * * * *" },
  { label: "Daily 09:00", expr: "0 9 * * *" },
  { label: "Weekdays 09:00", expr: "0 9 * * 1-5" },
  { label: "Weekly, Mon 09:00", expr: "0 9 * * 1" },
  { label: "Monthly, 1st 09:00", expr: "0 9 1 * *" },
];

const COMMON_TIME_ZONES = [
  "UTC",
  "Europe/London",
  "Europe/Dublin",
  "Europe/Paris",
  "Europe/Berlin",
  "Europe/Madrid",
  "Europe/Rome",
  "Europe/Amsterdam",
  "Europe/Stockholm",
  "Europe/Warsaw",
  "Europe/Istanbul",
  "America/New_York",
  "America/Chicago",
  "America/Denver",
  "America/Los_Angeles",
  "America/Sao_Paulo",
  "America/Mexico_City",
  "Asia/Kolkata",
  "Asia/Dubai",
  "Asia/Singapore",
  "Asia/Shanghai",
  "Asia/Tokyo",
  "Asia/Seoul",
  "Australia/Sydney",
  "Australia/Perth",
  "Pacific/Auckland",
  "Africa/Johannesburg",
  "Africa/Lagos",
  "Africa/Nairobi",
];

export function browserTimeZone(): string {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  } catch {
    return "UTC";
  }
}

/** Curated zones plus whatever the browser thinks it is, de-duplicated. */
export function timeZoneOptions(): string[] {
  const zones = new Set<string>(COMMON_TIME_ZONES);
  zones.add(browserTimeZone());
  return [...zones].sort((a, b) => a.localeCompare(b));
}

export function validateTimeZone(value: string): string | undefined {
  const timezone = value.trim();
  if (!timezone) return "Timezone is required.";
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: timezone });
    return undefined;
  } catch {
    return `"${timezone}" is not a known IANA timezone (for example Europe/London).`;
  }
}

const MONTH_ALIASES: Record<string, number> = {
  jan: 1, feb: 2, mar: 3, apr: 4, may: 5, jun: 6,
  jul: 7, aug: 8, sep: 9, oct: 10, nov: 11, dec: 12,
};

const DAY_ALIASES: Record<string, number> = {
  sun: 0, mon: 1, tue: 2, wed: 3, thu: 4, fri: 5, sat: 6,
};

interface CronFieldSpec {
  name: string;
  low: number;
  high: number;
  aliases?: Record<string, number>;
}

/** Mirrors taskflow's five-field vixie-cron semantics (weekday 7 = Sunday). */
const CRON_FIELDS: CronFieldSpec[] = [
  { name: "minute", low: 0, high: 59 },
  { name: "hour", low: 0, high: 23 },
  { name: "day of month", low: 1, high: 31 },
  { name: "month", low: 1, high: 12, aliases: MONTH_ALIASES },
  { name: "day of week", low: 0, high: 6, aliases: DAY_ALIASES },
];

function resolveCronAtom(
  text: string,
  spec: CronFieldSpec,
): number | string {
  const alias = spec.aliases?.[text];
  if (alias !== undefined) return alias;
  if (/^\d+$/.test(text)) return Number(text);
  return `"${text}" is not a valid ${spec.name} value`;
}

function validateCronField(
  field: string,
  spec: CronFieldSpec,
): string | undefined {
  if (!field) return `The ${spec.name} field is empty.`;
  const max = spec.name === "day of week" ? spec.high + 1 : spec.high;

  for (const part of field.split(",")) {
    const token = part.trim().toLowerCase();
    if (!token) return `Empty list item in the ${spec.name} field.`;

    const slash = token.indexOf("/");
    const rangeText = slash >= 0 ? token.slice(0, slash) : token;
    const stepText = slash >= 0 ? token.slice(slash + 1) : undefined;

    let step = 1;
    if (stepText !== undefined) {
      step = Number(stepText);
      if (!Number.isInteger(step) || step <= 0) {
        return `The step in "${part}" must be a positive whole number.`;
      }
    }
    if (!rangeText) return `Missing a value before the step in "${part}".`;

    let start: number;
    let end: number;
    if (rangeText === "*" || rangeText === "?") {
      start = spec.low;
      end = max;
    } else if (rangeText.includes("-")) {
      const [left, right] = rangeText.split("-");
      const resolvedStart = resolveCronAtom(left ?? "", spec);
      const resolvedEnd = resolveCronAtom(right ?? "", spec);
      if (typeof resolvedStart === "string") return resolvedStart;
      if (typeof resolvedEnd === "string") return resolvedEnd;
      start = resolvedStart;
      end = resolvedEnd;
      if (start > end) {
        return `Range "${rangeText}" starts after it ends in the ${spec.name} field.`;
      }
    } else {
      const atom = resolveCronAtom(rangeText, spec);
      if (typeof atom === "string") return atom;
      start = atom;
      end = stepText !== undefined ? max : atom;
    }

    for (let value = start; value <= end; value += step) {
      if (value < spec.low || value > max) {
        return `${value} is out of range for the ${spec.name} field (${spec.low}-${max}).`;
      }
    }
  }
  return undefined;
}

/** First problem with a five-field cron expression, or undefined if valid. */
export function validateCron(expr: string): string | undefined {
  const trimmed = expr.trim();
  if (!trimmed) return "Cron expression is required.";
  const fields = trimmed.split(/\s+/);
  if (fields.length !== 5) {
    return `Use five fields - minute hour day-of-month month day-of-week (got ${fields.length}).`;
  }
  for (let index = 0; index < fields.length; index += 1) {
    const spec = CRON_FIELDS[index];
    if (!spec) continue;
    const error = validateCronField(fields[index] ?? "", spec);
    if (error) return error;
  }
  return undefined;
}

function pad(value: number): string {
  return String(value).padStart(2, "0");
}

function describeDays(field: string): string {
  if (field === "1-5") return "weekdays";
  if (field === "0,6" || field === "6,0") return "weekends";
  const names = [
    "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
  ];
  return field
    .split(",")
    .map((part) => {
      const value = Number(part);
      const name = Number.isInteger(value) ? names[value % 7] : undefined;
      return name ? `${name}s` : part;
    })
    .join(", ");
}

/** Short human reading of a cron expression, or null when it isn't obvious. */
export function describeCron(expr: string): string | null {
  if (validateCron(expr)) return null;
  const [minute, hour, dom, month, dow] = expr.trim().split(/\s+/);
  if (!minute || !hour || !dom || !month || !dow) return null;

  if (
    minute === "*" && hour === "*" && dom === "*" && month === "*" && dow === "*"
  ) {
    return "Every minute";
  }
  const everyMinutes = /^\*\/(\d+)$/.exec(minute);
  if (
    everyMinutes && hour === "*" && dom === "*" && month === "*" && dow === "*"
  ) {
    return `Every ${everyMinutes[1]} minutes`;
  }
  if (
    /^\d+$/.test(minute) && hour === "*" && dom === "*" && month === "*" &&
    dow === "*"
  ) {
    return `Hourly at minute ${minute}`;
  }
  if (/^\d+$/.test(minute) && /^\d+$/.test(hour)) {
    const time = `${pad(Number(hour))}:${pad(Number(minute))}`;
    if (dom === "*" && month === "*" && dow === "*") return `Every day at ${time}`;
    if (dom === "*" && month === "*") return `At ${time} on ${describeDays(dow)}`;
    if (/^\d+$/.test(dom) && month === "*" && dow === "*") {
      return `At ${time} on day ${dom} of each month`;
    }
  }
  return null;
}

const UNIT_SECONDS: Record<IntervalUnit, number> = {
  seconds: 1,
  minutes: 60,
  hours: 3600,
};

export function defaultCronDraft(): TriggerDraft {
  return {
    kind: "cron",
    expr: CRON_PRESETS[0]?.expr ?? "*/5 * * * *",
    timezone: browserTimeZone(),
  };
}

export function defaultDraft(kind: TriggerKind): TriggerDraft {
  if (kind === "interval") return { kind: "interval", amount: "5", unit: "minutes" };
  if (kind === "once") return { kind: "once", runAt: "" };
  return defaultCronDraft();
}

function toDateTimeLocal(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

/** True when the console knows how to edit this trigger kind. */
export function isSupportedTrigger(trigger?: Trigger | null): boolean {
  return (
    trigger?.kind === "cron" ||
    trigger?.kind === "interval" ||
    trigger?.kind === "once"
  );
}

export function draftFromTrigger(trigger?: Trigger | null): TriggerDraft {
  if (!trigger) return defaultCronDraft();
  if (trigger.kind === "cron") {
    return {
      kind: "cron",
      expr: trigger.expr,
      timezone: trigger.timezone || browserTimeZone(),
    };
  }
  if (trigger.kind === "interval") {
    const { seconds, fixed_rate: fixedRate } = trigger;
    if (seconds % 3600 === 0) {
      return {
        kind: "interval",
        amount: String(seconds / 3600),
        unit: "hours",
        fixedRate,
      };
    }
    if (seconds % 60 === 0) {
      return {
        kind: "interval",
        amount: String(seconds / 60),
        unit: "minutes",
        fixedRate,
      };
    }
    return {
      kind: "interval",
      amount: String(seconds),
      unit: "seconds",
      fixedRate,
    };
  }
  if (trigger.kind === "once") {
    return { kind: "once", runAt: toDateTimeLocal(trigger.run_at) };
  }
  return defaultCronDraft();
}

export interface TriggerResult {
  trigger?: Trigger;
  errors: TriggerErrors;
}

/** Validate a draft and, when it is clean, convert it to the API trigger. */
export function draftToTrigger(draft: TriggerDraft): TriggerResult {
  if (draft.kind === "cron") {
    const expr = draft.expr.trim();
    const timezone = draft.timezone.trim();
    const exprError = validateCron(expr);
    const timezoneError = validateTimeZone(timezone);
    if (exprError || timezoneError) {
      return { errors: { expr: exprError, timezone: timezoneError } };
    }
    return { trigger: { kind: "cron", expr, timezone }, errors: {} };
  }

  if (draft.kind === "interval") {
    const amount = Number(draft.amount);
    if (!draft.amount.trim() || !Number.isFinite(amount) || amount <= 0) {
      return { errors: { interval: "Enter a duration greater than zero." } };
    }
    const seconds = Math.round(amount * UNIT_SECONDS[draft.unit] * 1000) / 1000;
    const trigger: Trigger = { kind: "interval", seconds };
    if (draft.fixedRate !== undefined) trigger.fixed_rate = draft.fixedRate;
    return { trigger, errors: {} };
  }

  if (!draft.runAt) {
    return { errors: { runAt: "Pick a date and time." } };
  }
  const date = new Date(draft.runAt);
  if (Number.isNaN(date.getTime())) {
    return { errors: { runAt: "Enter a valid date and time." } };
  }
  return { trigger: { kind: "once", run_at: date.toISOString() }, errors: {} };
}

/** One-line label plus a secondary detail for trigger summaries. */
export function describeTrigger(trigger?: Trigger | null): {
  label: string;
  detail?: string;
} {
  if (!trigger) return { label: "No trigger" };
  switch (trigger.kind) {
    case "cron":
      return { label: "Cron", detail: `${trigger.expr} · ${trigger.timezone}` };
    case "interval":
      return {
        label: `Every ${humanizeSeconds(trigger.seconds)}`,
        detail:
          trigger.fixed_rate === false
            ? "Measured from the previous fire"
            : "Fixed rate",
      };
    case "once":
      return { label: "Once", detail: formatDateTime(trigger.run_at) };
    default: {
      const kind = (trigger as { kind?: string }).kind;
      return { label: kind ? `${statusLabel(kind)} trigger` : "Unknown trigger" };
    }
  }
}

/** Compact trigger summary used in list rows and headers. */
export function triggerText(trigger?: Trigger | null): string {
  const { label, detail } = describeTrigger(trigger);
  return detail ? `${label} · ${detail}` : label;
}
