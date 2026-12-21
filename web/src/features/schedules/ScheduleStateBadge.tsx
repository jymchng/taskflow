import { Badge } from "@/components/ui";
import { statusLabel, toneForStatus } from "@/lib/status";
import type { Schedule } from "@/types/api";

export function ScheduleStateBadge({
  schedule,
  className,
}: {
  schedule: Pick<Schedule, "enabled" | "status">;
  className?: string;
}) {
  const label = schedule.enabled ? "Enabled" : statusLabel(schedule.status);
  const tone = schedule.enabled ? "success" : toneForStatus(schedule.status);
  return (
    <Badge dot tone={tone} className={className}>
      {label}
    </Badge>
  );
}

export function RunStatusBadge({
  status,
  className,
}: {
  status?: string | null;
  className?: string;
}) {
  return (
    <Badge tone={toneForStatus(status)} className={className}>
      {statusLabel(status)}
    </Badge>
  );
}
