import { ArrowUpRight, Server } from "lucide-react";
import type { ReactNode } from "react";
import { Link } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import {
  Badge,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Skeleton,
} from "@/components/ui";
import { API_BASE_URL, normalizeError } from "@/lib/api";
import { useHealth } from "@/lib/queries";
import { toneForStatus } from "@/lib/status";

function Row({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex items-center justify-between gap-3 border-b border-line/70 py-2 last:border-b-0">
      <dt className="text-sm text-muted">{label}</dt>
      <dd className="min-w-0 truncate text-right text-sm text-ink">{children}</dd>
    </div>
  );
}

/** Connection facts pulled from /api/health. */
export function BackendPanel() {
  const { data, error, isLoading, refetch } = useHealth();

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Backend</CardTitle>
          <CardDescription>The service this console talks to.</CardDescription>
        </div>
        <Server aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        {isLoading ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-6 w-full" />
            <Skeleton className="h-6 w-full" />
            <Skeleton className="h-6 w-2/3" />
          </div>
        ) : error ? (
          <ErrorState
            compact
            error={normalizeError(error)}
            onRetry={() => void refetch()}
          />
        ) : data ? (
          <>
            <dl className="flex flex-col">
              <Row label="Scheduler">
                <Badge
                  dot
                  tone={data.scheduler_running ? "success" : "warning"}
                >
                  {data.scheduler_running ? "Running" : "Stopped"}
                </Badge>
              </Row>
              <Row label="API version">
                <span className="font-mono text-xs">{data.version}</span>
              </Row>
              <Row label="Database">
                <span className="font-mono text-xs">{data.database}</span>
              </Row>
              <Row label="Status">
                <Badge tone={toneForStatus(data.status)}>{data.status}</Badge>
              </Row>
              <Row label="Base URL">
                <span className="font-mono text-xs">{API_BASE_URL}</span>
              </Row>
            </dl>
            <Link
              to="/settings"
              className="inline-flex w-fit items-center gap-1 rounded-sm text-sm font-medium text-accent transition-colors hover:text-accent-strong"
            >
              Connection settings
              <ArrowUpRight aria-hidden="true" className="size-3.5" />
            </Link>
          </>
        ) : null}
      </CardContent>
    </Card>
  );
}
