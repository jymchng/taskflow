import { Badge } from "@/components/ui";
import { runStatusTone } from "@/features/runs/lib/status";
import { statusLabel } from "@/lib/status";

export interface RunStatusBadgeProps {
  status?: string | null;
  className?: string;
}

/** Status pill for a run; the dot mirrors the badge tone. */
export function RunStatusBadge({ status, className }: RunStatusBadgeProps) {
  return (
    <Badge tone={runStatusTone(status)} dot className={className}>
      {statusLabel(status)}
    </Badge>
  );
}
