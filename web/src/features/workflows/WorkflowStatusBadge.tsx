import { Badge } from "@/components/ui";
import { workflowStatusTone } from "@/features/workflows/lib/status";
import { statusLabel } from "@/lib/status";

/** Status pill for a workflow, one of its steps or a compensation. */
export function WorkflowStatusBadge({ status }: { status?: string | null }) {
  return (
    <Badge tone={workflowStatusTone(status)} dot>
      {statusLabel(status)}
    </Badge>
  );
}
