import { History } from "lucide-react";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState } from "@/components/ui";

// TODO(feature): replace with the runs list - schedule/status/limit filters
// over GET /api/runs plus a link into each run.
export function RunsPage() {
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Runs"
        description="Executions across every schedule, newest first."
      />
      <EmptyState
        icon={<History aria-hidden="true" className="size-4" />}
        title="The runs list is next"
        description="Filterable run history with status, duration and error details."
        className="py-16"
      />
    </div>
  );
}
