import { useIsFetching, useQueryClient } from "@tanstack/react-query";
import { Plus, RefreshCw, Send } from "lucide-react";
import { Link } from "react-router-dom";

import { BackendPanel } from "@/components/dashboard/BackendPanel";
import { CountersPanel } from "@/components/dashboard/CountersPanel";
import { HealthStrip } from "@/components/dashboard/HealthStrip";
import { RecentActivity } from "@/components/dashboard/RecentActivity";
import { UpcomingRuns } from "@/components/dashboard/UpcomingRuns";
import { PageHeader } from "@/components/layout/PageHeader";
import { Button, Spinner, buttonStyles } from "@/components/ui";

export function DashboardPage() {
  const queryClient = useQueryClient();
  const isFetching = useIsFetching() > 0;

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Overview"
        description="Scheduler health, workload counters and the latest activity from the taskflow API."
        actions={
          <>
            <Button
              variant="secondary"
              onClick={() => void queryClient.invalidateQueries()}
              disabled={isFetching}
            >
              {isFetching ? (
                <Spinner size="sm" />
              ) : (
                <RefreshCw aria-hidden="true" className="size-3.5" />
              )}
              Refresh
            </Button>
            <Link
              to="/submissions"
              className={buttonStyles({ variant: "secondary" })}
            >
              <Send aria-hidden="true" className="size-4" />
              Submissions
            </Link>
            <Link
              to="/schedules/new"
              className={buttonStyles({ variant: "primary" })}
            >
              <Plus aria-hidden="true" className="size-4" />
              New schedule
            </Link>
          </>
        }
      />

      <HealthStrip />

      <div className="grid gap-5 lg:grid-cols-[minmax(0,1.15fr)_minmax(0,0.85fr)] lg:items-start">
        <div className="flex min-w-0 flex-col gap-5">
          <UpcomingRuns />
          <RecentActivity />
        </div>
        <div className="flex min-w-0 flex-col gap-5">
          <CountersPanel />
          <BackendPanel />
        </div>
      </div>
    </div>
  );
}
