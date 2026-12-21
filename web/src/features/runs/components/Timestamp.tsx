import { formatDateTime, formatRelative } from "@/lib/format";

export interface TimestampProps {
  value?: string | null;
  /** Shared clock from useNow so the relative half stays fresh. */
  now: number;
  fallback?: string;
}

/** Absolute time with a relative second line - one fact, two readings. */
export function Timestamp({ value, now, fallback = "Not recorded" }: TimestampProps) {
  if (!value) return <span className="text-subtle">{fallback}</span>;
  return (
    <span className="flex min-w-0 flex-col gap-0.5">
      <span className="truncate" title={value}>
        {formatDateTime(value)}
      </span>
      <span className="text-xs text-subtle">{formatRelative(value, now)}</span>
    </span>
  );
}
