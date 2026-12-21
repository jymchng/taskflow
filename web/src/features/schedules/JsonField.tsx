import { Wand2 } from "lucide-react";

import { Button } from "@/components/ui";
import { cn } from "@/lib/cn";
import { formatJson } from "@/features/schedules/json";

export interface JsonFieldProps {
  id: string;
  label: string;
  value: string;
  onChange: (value: string) => void;
  hint?: string;
  error?: string;
  placeholder?: string;
  rows?: number;
  disabled?: boolean;
  className?: string;
}

/**
 * Monospace JSON editor with inline validation. Format only rewrites the text
 * when it already parses, so a typo is never silently "fixed".
 */
export function JsonField({
  id,
  label,
  value,
  onChange,
  hint,
  error,
  placeholder,
  rows = 5,
  disabled = false,
  className,
}: JsonFieldProps) {
  const hintId = hint ? `${id}-hint` : undefined;
  const errorId = error ? `${id}-error` : undefined;
  const describedBy = [hintId, errorId].filter(Boolean).join(" ") || undefined;

  return (
    <div className={cn("flex w-full flex-col gap-1.5", className)}>
      <div className="flex items-center justify-between gap-2">
        <label htmlFor={id} className="text-sm font-medium text-ink">
          {label}
        </label>
        <Button
          size="sm"
          variant="ghost"
          onClick={() => onChange(formatJson(value))}
          disabled={disabled || !value.trim()}
          title="Pretty-print this JSON"
        >
          <Wand2 aria-hidden="true" className="size-3.5" />
          Format
        </Button>
      </div>
      <textarea
        id={id}
        rows={rows}
        value={value}
        onChange={(event) => onChange(event.target.value)}
        aria-invalid={error ? true : undefined}
        aria-describedby={describedBy}
        placeholder={placeholder}
        spellCheck={false}
        autoComplete="off"
        disabled={disabled}
        className={cn(
          "w-full resize-y rounded-md border border-line-strong bg-surface px-3 py-2 font-mono text-xs leading-relaxed text-ink",
          "placeholder:text-subtle transition-colors hover:border-muted/60",
          "disabled:cursor-not-allowed disabled:opacity-60",
          "aria-[invalid=true]:border-danger",
        )}
      />
      {hint && !error && (
        <p id={hintId} className="text-xs text-muted">
          {hint}
        </p>
      )}
      {error && (
        <p id={errorId} className="text-xs text-danger">
          {error}
        </p>
      )}
    </div>
  );
}
