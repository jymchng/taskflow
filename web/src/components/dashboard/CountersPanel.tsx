import { Activity } from "lucide-react";
import type { ReactNode } from "react";

import { ErrorState } from "@/components/common/ErrorState";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Skeleton,
} from "@/components/ui";
import { normalizeError } from "@/lib/api";
import { formatNumber } from "@/lib/format";
import { useStats } from "@/lib/queries";
import { TONE_DOT, type Tone } from "@/lib/status";

function Metric({
  label,
  value,
  tone,
}: {
  label: string;
  value?: number;
  tone: Tone;
}) {
  return (
    <div className="flex items-center justify-between gap-2 rounded-md bg-surface-2/60 px-2.5 py-2">
      <dt className="flex items-center gap-1.5 text-xs text-muted">
        <span
          aria-hidden="true"
          className={`size-1.5 rounded-full ${TONE_DOT[tone]}`}
        />
        {label}
      </dt>
      <dd className="text-sm font-medium text-ink" data-numeric>
        {formatNumber(value)}
      </dd>
    </div>
  );
}

function CounterBlock({
  title,
  total,
  children,
}: {
  title: string;
  total?: number;
  children: ReactNode;
}) {
  const headingId = `counter-${title.toLowerCase()}`;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-2">
      <div className="flex items-baseline justify-between gap-3">
        <h4 id={headingId} className="text-sm font-medium text-ink">
          {title}
        </h4>
        <span
          className="text-2xl font-semibold tracking-tight text-ink"
          data-numeric
        >
          {formatNumber(total)}
        </span>
      </div>
      <dl className="grid grid-cols-2 gap-1.5">{children}</dl>
    </section>
  );
}

/** Schedule and run counters, grouped so totals and breakdowns read together. */
export function CountersPanel() {
  const { data, error, isLoading, refetch } = useStats();

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Counters</CardTitle>
          <CardDescription>As reported by /api/stats.</CardDescription>
        </div>
        <Activity aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {isLoading ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-full" />
          </div>
        ) : error ? (
          <ErrorState
            compact
            error={normalizeError(error)}
            onRetry={() => void refetch()}
          />
        ) : data ? (
          <>
            <CounterBlock title="Schedules" total={data.schedules.total}>
              <Metric
                label="Active"
                value={data.schedules.by_status?.active}
                tone="success"
              />
              <Metric
                label="Paused"
                value={data.schedules.by_status?.paused}
                tone="warning"
              />
            </CounterBlock>
            <div className="border-t border-line" aria-hidden="true" />
            <CounterBlock title="Runs" total={data.runs.total}>
              <Metric
                label="Running"
                value={data.runs.by_status?.running}
                tone="info"
              />
              <Metric
                label="Succeeded"
                value={data.runs.by_status?.succeeded}
                tone="success"
              />
              <Metric
                label="Failed"
                value={data.runs.by_status?.failed}
                tone="danger"
              />
            </CounterBlock>
          </>
        ) : null}
      </CardContent>
    </Card>
  );
}
