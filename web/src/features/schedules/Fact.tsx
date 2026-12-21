import type { ReactNode } from "react";

import { cn } from "@/lib/cn";

export interface FactProps {
  label: string;
  children: ReactNode;
  mono?: boolean;
  className?: string;
}

/** One label/value row used by the detail and settings summaries. */
export function Fact({ label, children, mono = false, className }: FactProps) {
  return (
    <div
      className={cn(
        "flex flex-col gap-0.5 border-b border-line/70 py-2 first:pt-0 last:border-b-0 last:pb-0",
        "sm:flex-row sm:items-baseline sm:justify-between sm:gap-4",
        className,
      )}
    >
      <dt className="shrink-0 text-sm text-muted">{label}</dt>
      <dd
        className={cn(
          "min-w-0 text-sm text-ink sm:text-right",
          mono && "font-mono text-xs",
        )}
      >
        {children}
      </dd>
    </div>
  );
}
