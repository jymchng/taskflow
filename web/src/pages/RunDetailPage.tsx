import { useParams } from "react-router-dom";

import { RunDetail } from "@/features/runs";

/** `/runs/:id` - single run detail. */
export function RunDetailPage() {
  const { id } = useParams<{ id: string }>();
  if (!id) return null;
  return <RunDetail runId={id} />;
}
