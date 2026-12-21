import type { HTMLAttributes } from "react";

import { cn } from "@/lib/cn";

/** Loading placeholder. Size and shape come from the caller's classes. */
export function Skeleton({ className, ...props }: HTMLAttributes<HTMLDivElement>) {
  return (
    <div
      aria-hidden="true"
      className={cn("animate-pulse rounded-md bg-surface-3", className)}
      {...props}
    />
  );
}
