import { CalendarPlus } from "lucide-react";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState } from "@/components/ui";

// TODO(feature): replace with the schedule composer - task picker, trigger
// editor (cron / interval / once), validation and POST /api/schedules.
export function ScheduleNewPage() {
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="New schedule"
        description="Pick a task, choose a trigger and put it on the scheduler."
      />
      <EmptyState
        icon={<CalendarPlus aria-hidden="true" className="size-4" />}
        title="The schedule composer is next"
        description="Cron, interval and one-off triggers will be editable here."
        className="py-16"
      />
    </div>
  );
}
