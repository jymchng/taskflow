import { ArrowLeft, RefreshCw } from "lucide-react";
import { Link } from "react-router-dom";

import { ArgumentsNotice } from "@/components/common/ArgumentsNotice";
import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Skeleton,
  Spinner,
  buttonStyles,
} from "@/components/ui";
import { LiveIndicator } from "@/features/runs/components/LiveIndicator";
import { RunErrorCard } from "@/features/runs/components/RunErrorCard";
import { RunScheduleCard } from "@/features/runs/components/RunScheduleCard";
import { RunSummaryCard } from "@/features/runs/components/RunSummaryCard";
import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import { useNow } from "@/features/runs/hooks/use-now";
import { isRunActive, runTitle } from "@/features/runs/lib/status";
import { useRunQuery } from "@/features/runs/queries";
import { normalizeError } from "@/lib/api";
import { shortId } from "@/lib/format";
import { statusLabel } from "@/lib/status";

/** `/runs/:id` - one run's metadata, timing, error and schedule. */
export function RunDetail({ runId }: { runId: string }) {
  const now = useNow();
  const visible = useDocumentVisible();
  const runQuery = useRunQuery(runId);
  const run = runQuery.data;
  const active = isRunActive(run?.status);

  const error = runQuery.error ? normalizeError(runQuery.error) : null;
  const notFound = error?.code === "run_not_found";

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title={run ? runTitle(run) : "Run detail"}
        description={
          run
            ? `Run ${shortId(run.id, 12)} · ${statusLabel(run.status)}`
            : "Status, timing, errors and attempts for a single execution."
        }
        actions={
          <>
            {active && visible && <LiveIndicator state="live" />}
            {active && !visible && <LiveIndicator state="paused" />}
            <Button
              variant="secondary"
              onClick={() => void runQuery.refetch()}
              disabled={runQuery.isFetching}
            >
              {runQuery.isFetching ? (
                <Spinner size="sm" />
              ) : (
                <RefreshCw aria-hidden="true" className="size-3.5" />
              )}
              Refresh
            </Button>
            <Link
              to="/runs"
              className={buttonStyles({ variant: "ghost" })}
            >
              <ArrowLeft aria-hidden="true" className="size-3.5" />
              All runs
            </Link>
          </>
        }
      />

      {runQuery.isLoading ? (
        <div className="grid gap-5 lg:grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)]">
          <Skeleton className="h-64 w-full" />
          <Skeleton className="h-44 w-full" />
        </div>
      ) : error ? (
        <div className="flex flex-col items-start gap-3">
          <ErrorState
            error={error}
            title={notFound ? "Run not found" : "Couldn't load this run"}
            onRetry={
              notFound ? undefined : () => void runQuery.refetch()
            }
            className="w-full"
          />
          <Link
            to="/runs"
            className={buttonStyles({ variant: "secondary", size: "sm" })}
          >
            <ArrowLeft aria-hidden="true" className="size-3.5" />
            Back to runs
          </Link>
        </div>
      ) : run ? (
        <div className="grid gap-5 lg:grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)] lg:items-start">
          <div className="flex min-w-0 flex-col gap-5">
            <RunSummaryCard run={run} now={now} />
            <ArgumentsNotice
              reason={run.arguments_error}
              record="run"
              id={run.id}
              status={run.status}
            />
            <RunErrorCard error={run.error} />
          </div>
          <div className="flex min-w-0 flex-col gap-5">
            <RunScheduleCard scheduleId={run.schedule_id ?? null} now={now} />
          </div>
        </div>
      ) : null}
    </div>
  );
}
