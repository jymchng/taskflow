import { RefreshCw } from "lucide-react";

import { ErrorState } from "@/components/common/ErrorState";
import { Badge, Skeleton } from "@/components/ui";
import { normalizeError } from "@/lib/api";
import { formatRelative } from "@/lib/format";
import { useHealth } from "@/lib/queries";
import { statusLabel, toneForStatus } from "@/lib/status";

function Meta({ label, value }: { label: string; value: string }) {
  return (
    <div className="flex min-w-0 items-baseline gap-1.5">
      <dt className="text-subtle">{label}</dt>
      <dd className="min-w-0 break-all font-mono text-muted">{value}</dd>
    </div>
  );
}

/** One-line answer to "is the scheduler alive?", with the evidence beside it. */
export function HealthStrip() {
  const { data, error, isLoading, isFetching, refetch, dataUpdatedAt } =
    useHealth();

  if (isLoading) {
    return <Skeleton className="h-[62px] w-full rounded-lg" />;
  }

  if (error || !data) {
    return (
      <ErrorState
        title="Can't reach the taskflow API"
        error={normalizeError(error)}
        onRetry={() => void refetch()}
      />
    );
  }

  const running = data.scheduler_running;

  return (
    <section
      aria-label="Scheduler health"
      className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-line bg-surface px-4 py-3 shadow-card"
    >
      <div className="flex min-w-0 items-center gap-3">
        <span
          aria-hidden="true"
          className={`size-2.5 shrink-0 rounded-full ${running ? "bg-success" : "bg-warning"}`}
        />
        <div className="min-w-0">
          <p className="flex items-center gap-2 text-sm font-medium text-ink">
            {running ? "Scheduler running" : "Scheduler stopped"}
            <Badge tone={toneForStatus(data.status)}>{statusLabel(data.status)}</Badge>
          </p>
          <p className="truncate text-xs text-muted">
            Health from <span className="font-mono">/api/health</span>
            {dataUpdatedAt > 0 &&
              ` · checked ${formatRelative(new Date(dataUpdatedAt).toISOString())}`}
          </p>
        </div>
      </div>

      <div className="flex min-w-0 items-center gap-4">
        <dl className="flex min-w-0 flex-wrap items-center gap-x-5 gap-y-1 text-xs">
          <Meta label="Version" value={data.version} />
          <Meta label="Database" value={data.database} />
        </dl>
        <button
          type="button"
          onClick={() => void refetch()}
          disabled={isFetching}
          aria-label="Refresh health"
          title="Refresh health"
          className="inline-flex size-8 items-center justify-center rounded-md text-muted transition-colors hover:bg-surface-2 hover:text-ink disabled:opacity-50"
        >
          <RefreshCw
            aria-hidden="true"
            className={`size-3.5 ${isFetching ? "animate-spin" : ""}`}
          />
        </button>
      </div>
    </section>
  );
}
