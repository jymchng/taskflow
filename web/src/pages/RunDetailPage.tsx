import { FileText, History, ListTree } from "lucide-react";
import { useParams } from "react-router-dom";

import { PageHeader } from "@/components/layout/PageHeader";
import {
  EmptyState,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@/components/ui";
import { shortId } from "@/lib/format";

// TODO(feature): replace with run detail - status, timing, error and logs from
// GET /api/runs/{id}, with retry/cancel actions where the API supports them.
export function RunDetailPage() {
  const { id } = useParams<{ id: string }>();

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title={`Run ${shortId(id, 12)}`}
        description="Status, timing, errors and logs for a single execution."
      />
      <Tabs defaultValue="overview">
        <TabsList aria-label="Run detail sections">
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="logs">Logs</TabsTrigger>
        </TabsList>
        <TabsContent value="overview">
          <EmptyState
            icon={<ListTree aria-hidden="true" className="size-4" />}
            title="Run overview is next"
            description="Timing, status transitions and error details will appear here."
            className="py-14"
          />
        </TabsContent>
        <TabsContent value="logs">
          <EmptyState
            icon={<FileText aria-hidden="true" className="size-4" />}
            title="Run logs are next"
            description="Captured output and tracebacks for this run."
            className="py-14"
          />
        </TabsContent>
      </Tabs>
      <p className="flex items-center gap-1.5 text-xs text-subtle">
        <History aria-hidden="true" className="size-3.5" />
        Data will come from GET /api/runs/{shortId(id)}.
      </p>
    </div>
  );
}
