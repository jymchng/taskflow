import { CalendarClock, Plus } from "lucide-react";
import { Link } from "react-router-dom";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState, buttonStyles } from "@/components/ui";

// TODO(feature): replace with the schedules list - filters, table, pause /
// resume / run-now actions and links to schedule detail.
export function SchedulesPage() {
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Schedules"
        description="Browse, pause and edit recurring and one-off schedules."
        actions={
          <Link to="/schedules/new" className={buttonStyles({ variant: "primary" })}>
            <Plus aria-hidden="true" className="size-4" />
            New schedule
          </Link>
        }
      />
      <EmptyState
        icon={<CalendarClock aria-hidden="true" className="size-4" />}
        title="The schedule list is next"
        description="Filters, lifecycle actions and schedule detail will land in this route."
        action={
          <Link
            to="/schedules/new"
            className={buttonStyles({ variant: "secondary", size: "sm" })}
          >
            Create a schedule
          </Link>
        }
        className="py-16"
      />
    </div>
  );
}
