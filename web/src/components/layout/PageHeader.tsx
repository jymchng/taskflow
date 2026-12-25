import type { ReactNode } from "react";

import { cn } from "@/lib/cn";
import { usePageHeadingFocus } from "@/lib/page-focus";

export interface PageHeaderProps {
  title: string;
  description?: string;
  actions?: ReactNode;
  className?: string;
}

/** The page's single heading block, separated from content by a hairline. */
export function PageHeader({
  title,
  description,
  actions,
  className,
}: PageHeaderProps) {
  const headingRef = usePageHeadingFocus();

  return (
    <header
      className={cn(
        "flex flex-col gap-4 border-b border-line pb-5 sm:flex-row sm:items-end sm:justify-between",
        className,
      )}
    >
      <div className="flex min-w-0 flex-col gap-1">
        <h1
          ref={headingRef}
          tabIndex={-1}
          className="break-words rounded-sm text-2xl font-semibold tracking-tight text-ink sm:text-3xl"
        >
          {title}
        </h1>
        {description && (
          <p className="max-w-2xl text-sm text-muted">{description}</p>
        )}
      </div>
      {actions && (
        <div className="flex flex-wrap items-center gap-2">{actions}</div>
      )}
    </header>
  );
}
