import { AlertTriangle, RotateCw } from "lucide-react";

import { Button } from "@/components/ui";
import { cn } from "@/lib/cn";
import type { ApiErrorShape } from "@/types/api";

export interface ErrorStateProps {
  error: ApiErrorShape;
  title?: string;
  onRetry?: () => void;
  compact?: boolean;
  className?: string;
}

/** Inline, normalized API failure with an optional retry. */
export function ErrorState({
  error,
  title = "Couldn't load this section",
  onRetry,
  compact = false,
  className,
}: ErrorStateProps) {
  return (
    <div
      role="alert"
      className={cn(
        "flex flex-col items-start gap-2 rounded-lg border border-danger/25 bg-danger-soft px-4 py-3",
        compact && "px-3 py-2.5",
        className,
      )}
    >
      <div className="flex items-center gap-2 text-sm font-medium text-danger">
        <AlertTriangle aria-hidden="true" className="size-4 shrink-0" />
        {title}
      </div>
      <p className="text-sm text-danger/90">{error.message}</p>
      {error.hint && <p className="text-xs text-danger/80">{error.hint}</p>}
      <div className="flex items-center gap-3">
        <span className="font-mono text-2xs text-danger/70">{error.code}</span>
        {onRetry && (
          <Button size="sm" variant="secondary" onClick={onRetry}>
            <RotateCw aria-hidden="true" className="size-3.5" />
            Retry
          </Button>
        )}
      </div>
    </div>
  );
}
