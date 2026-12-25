import { useParams } from "react-router-dom";

import { WorkflowDetail } from "@/features/workflows";

/** `/workflows/:id` - one execution's step graph. */
export function WorkflowDetailPage() {
  const { id } = useParams<{ id: string }>();
  if (!id) return null;
  return <WorkflowDetail workflowId={id} />;
}
