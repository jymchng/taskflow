import { CalendarClock } from "lucide-react";
import { useParams } from "react-router-dom";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState } from "@/components/ui";
import { shortId } from "@/lib/format";

// TODO(feature): replace with schedule detail - trigger summary, status,
// lifecycle actions (pause / resume / run-now / delete) and run history.
export function ScheduleDetailPage() {
  const { id } = useParams<{ id: string }>();

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Schedule detail"
        description={`Schedule ${shortId(id, 12)} - trigger, status and history.`}
      />
      <EmptyState
        icon={<CalendarClock aria-hidden="true" className="size-4" />}
        title="Schedule detail is next"
        description="This route will show the schedule's trigger, lifecycle controls and runs."
        className="py-16"
      />
    </div>
  );
}
