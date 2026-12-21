import { CopyButton } from "@/features/runs/components/CopyButton";
import { Meta } from "@/features/runs/components/Meta";
import { RunStatusBadge } from "@/features/runs/components/RunStatusBadge";
import { Timestamp } from "@/features/runs/components/Timestamp";
import { isRunActive, runDurationLabel } from "@/features/runs/lib/status";
import { Card, CardContent, CardHeader } from "@/components/ui";
import type { Run } from "@/types/api";

export interface RunSummaryCardProps {
  run: Run;
  now: number;
}

/** Identity, state and timing for one run. */
export function RunSummaryCard({ run, now }: RunSummaryCardProps) {
  const active = isRunActive(run.status);
  const attempts = run.attempts;

  return (
    <Card>
      <CardHeader className="flex-wrap items-center gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <RunStatusBadge status={run.status} />
        </div>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        <div className="flex min-w-0 items-center gap-1">
          <span className="break-all font-mono text-xs text-muted">{run.id}</span>
          <CopyButton value={run.id} label="Run ID" />
        </div>

        <dl className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
          <Meta label="Task">{run.task_name || "Unnamed task"}</Meta>
          <Meta label="Queue">
            {run.queue ? (
              <span className="font-mono text-xs">{run.queue}</span>
            ) : (
              <span className="text-subtle">Not recorded</span>
            )}
          </Meta>
          <Meta label="Attempts">
            {typeof attempts === "number" ? (
              <span>
                <span data-numeric>{attempts}</span>
                {attempts > 1 && (
                  <span className="text-xs text-muted"> · retried</span>
                )}
              </span>
            ) : (
              <span className="text-subtle">Not recorded</span>
            )}
          </Meta>
          <Meta label="Started">
            <Timestamp value={run.started_at} now={now} fallback="Not started" />
          </Meta>
          <Meta label="Finished">
            <Timestamp
              value={run.finished_at}
              now={now}
              fallback={active ? "In progress" : "Not recorded"}
            />
          </Meta>
          <Meta label="Duration">
            <span data-numeric>
              {runDurationLabel(run, now)}
              {active && run.duration_ms == null && (
                <span className="text-xs text-muted"> so far</span>
              )}
            </span>
          </Meta>
        </dl>
      </CardContent>
    </Card>
  );
}
