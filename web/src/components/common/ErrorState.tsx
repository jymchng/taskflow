import { AlertTriangle, RotateCw } from "lucide-react";
import { useEffect, useRef } from "react";
import { Link } from "react-router-dom";

import { Button } from "@/components/ui";
import { cn } from "@/lib/cn";
import type { ApiErrorShape } from "@/types/api";

export interface ErrorStateProps {
  error: ApiErrorShape;
  title?: string;
  onRetry?: () => void;
  compact?: boolean;
  /**
   * Focus the error when it appears, which also scrolls it into view. For a
   * form the API refused: its button can be far below the error.
   */
  takeFocus?: boolean;
  className?: string;
}

/** Inline, normalized API failure with an optional retry. */
export function ErrorState({
  error,
  title = "Couldn't load this section",
  onRetry,
  compact = false,
  takeFocus = false,
  className,
}: ErrorStateProps) {
  const ref = useRef<HTMLDivElement>(null);
  // On mount only: callers may pass a new `error` object on every render.
  useEffect(() => {
    if (takeFocus) ref.current?.focus();
  }, [takeFocus]);

  return (
    <div
      ref={ref}
      role="alert"
      tabIndex={takeFocus ? -1 : undefined}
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
      <p className="text-sm text-danger">{error.message}</p>
      {error.hint && <p className="text-xs text-danger">{error.hint}</p>}
      <div className="flex items-center gap-3">
        <span className="font-mono text-2xs text-danger">{error.code}</span>
        {error.needsToken && (
          <Link
            to="/settings"
            className="rounded-sm text-sm font-medium text-danger underline underline-offset-4"
          >
            Open Settings
          </Link>
        )}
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
