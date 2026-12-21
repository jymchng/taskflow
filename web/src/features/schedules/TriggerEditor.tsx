import { CalendarClock, CalendarPlus, Timer } from "lucide-react";
import { useRef } from "react";

import { Button, Input, Select } from "@/components/ui";
import { humanizeSeconds } from "@/lib/format";
import {
  CRON_PRESETS,
  TRIGGER_KINDS,
  browserTimeZone,
  defaultDraft,
  describeCron,
  draftToTrigger,
  timeZoneOptions,
  type IntervalUnit,
  type TriggerDraft,
  type TriggerErrors,
  type TriggerKind,
} from "@/features/schedules/trigger";

const KIND_ICON = {
  cron: CalendarClock,
  interval: Timer,
  once: CalendarPlus,
} as const;

const INTERVAL_PRESETS: Array<{
  label: string;
  amount: string;
  unit: IntervalUnit;
}> = [
  { label: "1 min", amount: "1", unit: "minutes" },
  { label: "5 min", amount: "5", unit: "minutes" },
  { label: "15 min", amount: "15", unit: "minutes" },
  { label: "1 hour", amount: "1", unit: "hours" },
];

export interface TriggerEditorProps {
  value: TriggerDraft;
  onChange: (draft: TriggerDraft) => void;
  errors?: TriggerErrors;
  idPrefix?: string;
  disabled?: boolean;
}

/**
 * Trigger builder for the three console trigger shapes. Each kind remembers
 * its last draft while the editor is mounted, so toggling between cron and
 * interval does not discard what was typed.
 */
export function TriggerEditor({
  value,
  onChange,
  errors = {},
  idPrefix = "trigger",
  disabled = false,
}: TriggerEditorProps) {
  const memory = useRef<Partial<Record<TriggerKind, TriggerDraft>>>({});
  const timezones = timeZoneOptions();
  const timezoneListId = `${idPrefix}-timezones`;

  const selectKind = (kind: TriggerKind) => {
    if (kind === value.kind) return;
    memory.current[value.kind] = value;
    onChange(memory.current[kind] ?? defaultDraft(kind));
  };

  const intervalPreview = (() => {
    const result = draftToTrigger(value);
    if (value.kind !== "interval" || !result.trigger) return null;
    return result.trigger.kind === "interval"
      ? humanizeSeconds(result.trigger.seconds)
      : null;
  })();

  const onceInPast = (() => {
    if (value.kind !== "once" || !value.runAt) return false;
    const date = new Date(value.runAt);
    return !Number.isNaN(date.getTime()) && date.getTime() < Date.now();
  })();

  const cronReading =
    value.kind === "cron" ? describeCron(value.expr) : null;

  return (
    <div className="flex flex-col gap-4">
      <fieldset className="flex flex-col gap-1.5" disabled={disabled}>
        <legend className="text-sm font-medium text-ink">Trigger type</legend>
        <div className="grid grid-cols-3 gap-1 rounded-lg border border-line bg-surface-2 p-1">
          {TRIGGER_KINDS.map((kind) => {
            const Icon = KIND_ICON[kind.value];
            return (
              <label
                key={kind.value}
                className="flex cursor-pointer items-center justify-center gap-1.5 rounded-md px-2 py-1.5 text-sm font-medium text-muted transition-colors hover:text-ink has-[:checked]:bg-surface has-[:checked]:text-ink has-[:checked]:shadow-card has-[:focus-visible]:outline has-[:focus-visible]:outline-2 has-[:focus-visible]:outline-offset-2 has-[:focus-visible]:outline-focus"
              >
                <input
                  type="radio"
                  name={`${idPrefix}-kind`}
                  value={kind.value}
                  checked={value.kind === kind.value}
                  onChange={() => selectKind(kind.value)}
                  className="sr-only"
                  aria-describedby={`${idPrefix}-${kind.value}-description`}
                />
                <Icon aria-hidden="true" className="size-3.5 shrink-0" />
                <span>{kind.label}</span>
                <span id={`${idPrefix}-${kind.value}-description`} className="sr-only">
                  {kind.short}
                </span>
              </label>
            );
          })}
        </div>
      </fieldset>

      {value.kind === "cron" && (
        <div className="flex flex-col gap-3">
          <Input
            id={`${idPrefix}-cron-expr`}
            label="Cron expression"
            value={value.expr}
            onChange={(event) => onChange({ ...value, expr: event.target.value })}
            error={errors.expr}
            hint="minute hour day-of-month month day-of-week"
            placeholder="*/5 * * * *"
            spellCheck={false}
            autoComplete="off"
            className="font-mono"
            disabled={disabled}
          />
          <div
            className="flex flex-wrap items-center gap-1.5"
            role="group"
            aria-label="Common cron presets"
          >
            {CRON_PRESETS.map((preset) => (
              <Button
                key={preset.expr}
                size="sm"
                variant={value.expr.trim() === preset.expr ? "secondary" : "ghost"}
                aria-pressed={value.expr.trim() === preset.expr}
                onClick={() => onChange({ ...value, expr: preset.expr })}
                disabled={disabled}
              >
                {preset.label}
              </Button>
            ))}
          </div>
          {cronReading && (
            <p className="text-xs text-muted">
              Reads as <span className="font-medium text-ink">{cronReading}</span>.
            </p>
          )}
          <Input
            id={`${idPrefix}-timezone`}
            label="Timezone"
            list={timezoneListId}
            value={value.timezone}
            onChange={(event) =>
              onChange({ ...value, timezone: event.target.value })
            }
            error={errors.timezone}
            hint={`IANA timezone the expression is evaluated in. Browser zone: ${browserTimeZone()}.`}
            placeholder="UTC"
            spellCheck={false}
            autoComplete="off"
            disabled={disabled}
          />
          <datalist id={timezoneListId}>
            {timezones.map((zone) => (
              <option key={zone} value={zone} />
            ))}
          </datalist>
        </div>
      )}

      {value.kind === "interval" && (
        <div className="flex flex-col gap-3">
          <div className="grid gap-2 sm:grid-cols-[minmax(0,1fr)_10rem]">
            <Input
              id={`${idPrefix}-interval-amount`}
              label="Every"
              type="number"
              inputMode="decimal"
              min={0}
              step="any"
              value={value.amount}
              onChange={(event) =>
                onChange({ ...value, amount: event.target.value })
              }
              error={errors.interval}
              hint={intervalPreview ? `Fires every ${intervalPreview}.` : undefined}
              disabled={disabled}
            />
            <Select
              id={`${idPrefix}-interval-unit`}
              label="Unit"
              value={value.unit}
              onChange={(event) =>
                onChange({
                  ...value,
                  unit: event.target.value as IntervalUnit,
                })
              }
              disabled={disabled}
            >
              <option value="seconds">Seconds</option>
              <option value="minutes">Minutes</option>
              <option value="hours">Hours</option>
            </Select>
          </div>
          <div
            className="flex flex-wrap items-center gap-1.5"
            role="group"
            aria-label="Common interval presets"
          >
            {INTERVAL_PRESETS.map((preset) => (
              <Button
                key={preset.label}
                size="sm"
                variant={
                  value.amount === preset.amount && value.unit === preset.unit
                    ? "secondary"
                    : "ghost"
                }
                onClick={() =>
                  onChange({
                    ...value,
                    amount: preset.amount,
                    unit: preset.unit,
                  })
                }
                disabled={disabled}
              >
                {preset.label}
              </Button>
            ))}
          </div>
        </div>
      )}

      {value.kind === "once" && (
        <div className="flex flex-col gap-3">
          <Input
            id={`${idPrefix}-once-at`}
            label="Run at"
            type="datetime-local"
            value={value.runAt}
            onChange={(event) =>
              onChange({ ...value, runAt: event.target.value })
            }
            error={errors.runAt}
            hint={`Entered in your browser's timezone (${browserTimeZone()}) and sent as an exact instant.`}
            disabled={disabled}
          />
          {onceInPast && (
            <p className="text-xs text-warning">
              That time is in the past. The backend may fire the schedule
              immediately or mark it expired.
            </p>
          )}
        </div>
      )}
    </div>
  );
}
