import { Badge } from "@/components/ui";
import { submissionStatusTone } from "@/features/submissions/lib/status";
import { statusLabel } from "@/lib/status";

export interface SubmissionStatusBadgeProps {
  status?: string | null;
  className?: string;
}

/** Status pill for a submission; the dot mirrors the badge tone. */
export function SubmissionStatusBadge({
  status,
  className,
}: SubmissionStatusBadgeProps) {
  return (
    <Badge tone={submissionStatusTone(status)} dot className={className}>
      {statusLabel(status)}
    </Badge>
  );
}
