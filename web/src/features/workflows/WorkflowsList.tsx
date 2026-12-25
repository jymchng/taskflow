import {
  ChevronLeft,
  ChevronRight,
  RefreshCw,
  Workflow,
} from "lucide-react";
import { Link, useSearchParams } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Card,
  EmptyState,
  Select,
  Skeleton,
  Spinner,
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui";
import { LiveIndicator } from "@/features/runs/components/LiveIndicator";
import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import {
  WORKFLOW_STATUSES,
  isKnownWorkflowStatus,
  isWorkflowActive,
} from "@/features/workflows/lib/status";
import { useWorkflowsQuery } from "@/features/workflows/queries";
import { WorkflowStatusBadge } from "@/features/workflows/WorkflowStatusBadge";
import { normalizeError } from "@/lib/api";
import { shortId } from "@/lib/format";
import { statusLabel } from "@/lib/status";
import type { WorkflowInfo } from "@/types/api";

export const WORKFLOWS_PAGE_SIZE = 25;

function stepSummary(workflow: WorkflowInfo): string {
  const counts = Object.entries(workflow.steps_by_status)
    .map(([status, count]) => `${count} ${statusLabel(status).toLowerCase()}`)
    .join(", ");
  return counts || "No steps";
}

/** `/workflows` - recorded executions, filtered and paged by the API. */
export function WorkflowsList() {
  const visible = useDocumentVisible();
  // The URL holds the filter and page; values the API would reject with a 422
  // are ignored.
  const [searchParams, setSearchParams] = useSearchParams();
  const rawStatus = searchParams.get("status") ?? "";
  const status = isKnownWorkflowStatus(rawStatus) ? rawStatus : "";
  const rawOffset = Number(searchParams.get("offset"));
  const offset = Number.isSafeInteger(rawOffset) && rawOffset > 0 ? rawOffset : 0;

  const show = (next: { status: string; offset: number }) => {
    const params = new URLSearchParams();
    if (next.status) params.set("status", next.status);
    if (next.offset > 0) params.set("offset", String(next.offset));
    setSearchParams(params, { replace: true });
  };

  const query = useWorkflowsQuery({
    status: status || undefined,
    limit: WORKFLOWS_PAGE_SIZE,
    offset,
  });
  const page = query.data;
  const workflows = page?.data ?? [];
  const total = page?.meta.total ?? 0;
  // While the next page loads the previous one stays up; label what is shown.
  const shownOffset = page?.meta.offset ?? offset;
  const error = query.error ? normalizeError(query.error) : null;
  const active = workflows.some((item) => isWorkflowActive(item.status));

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Workflows"
        description="Workflow executions the scheduler recorded, newest first. Open one to see its step graph."
        actions={
          <>
            {active && (
              <LiveIndicator
                state={visible ? "live" : "paused"}
                subject="workflow"
              />
            )}
            <Button
              variant="secondary"
              onClick={() => void query.refetch()}
              disabled={query.isFetching}
            >
              {query.isFetching ? (
                <Spinner size="sm" />
              ) : (
                <RefreshCw aria-hidden="true" className="size-3.5" />
              )}
              Refresh
            </Button>
          </>
        }
      />

      <div className="sm:w-52">
        <Select
          label="Status"
          value={status}
          onChange={(event) => show({ status: event.target.value, offset: 0 })}
        >
          <option value="">All statuses</option>
          {WORKFLOW_STATUSES.map((value) => (
            <option key={value} value={value}>
              {statusLabel(value)}
            </option>
          ))}
        </Select>
      </div>

      {error && (
        <ErrorState
          error={error}
          title={
            page ? "Couldn't refresh the workflows" : "Couldn't load workflows"
          }
          onRetry={() => void query.refetch()}
        />
      )}

      {query.isLoading && (
        <Card
          role="status"
          aria-label="Loading workflows"
          className="flex flex-col gap-2 p-4"
        >
          {Array.from({ length: 5 }, (_, index) => (
            <Skeleton key={index} className="h-9 w-full" />
          ))}
        </Card>
      )}

      {page && (
        <Card
          className="overflow-hidden"
          aria-busy={query.isPlaceholderData}
        >
          {workflows.length > 0 ? (
            <Table>
              <TableCaption className="sr-only">
                Workflow executions, newest first. Each links to its step graph.
              </TableCaption>
              <TableHeader>
                <TableRow className="hover:bg-transparent">
                  <TableHead>Workflow</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead className="hidden sm:table-cell">Steps</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {workflows.map((workflow) => (
                  <TableRow key={workflow.id}>
                    <TableCell className="max-w-[20rem]">
                      <Link
                        to={`/workflows/${encodeURIComponent(workflow.id)}`}
                        className="group flex min-w-0 flex-col gap-0.5 rounded-sm"
                      >
                        <span className="truncate text-sm font-medium text-ink transition-colors group-hover:text-accent">
                          {workflow.name || "Unnamed workflow"}
                        </span>
                        <span
                          className="truncate font-mono text-2xs text-subtle"
                          title={workflow.id}
                        >
                          {shortId(workflow.id, 14)}
                        </span>
                      </Link>
                    </TableCell>
                    <TableCell>
                      <WorkflowStatusBadge status={workflow.status} />
                    </TableCell>
                    <TableCell className="hidden text-sm text-muted sm:table-cell">
                      {stepSummary(workflow)}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <div className="p-4">
              <EmptyState
                icon={<Workflow aria-hidden="true" className="size-4" />}
                title={
                  shownOffset > 0
                    ? "Nothing on this page"
                    : status
                      ? "No workflows match this status"
                      : "No workflows yet"
                }
                description={
                  shownOffset > 0 || status
                    ? undefined
                    : "Executions appear here once your code calls scheduler.run_workflow()."
                }
                action={
                  shownOffset > 0 || status ? (
                    <Button
                      variant="secondary"
                      size="sm"
                      onClick={() =>
                        show({ status: shownOffset > 0 ? status : "", offset: 0 })
                      }
                    >
                      {shownOffset > 0 ? "First page" : "Show all statuses"}
                    </Button>
                  ) : undefined
                }
              />
            </div>
          )}
          {workflows.length > 0 && (
            <nav
              aria-label="Workflow pages"
              className="flex flex-wrap items-center justify-between gap-3 border-t border-line px-4 py-2.5"
            >
              <p className="text-xs text-muted" aria-live="polite" data-numeric>
                {shownOffset + 1}–{shownOffset + workflows.length} of {total}
              </p>
              <div className="flex items-center gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  onClick={() =>
                    show({
                      status,
                      offset: Math.max(0, offset - WORKFLOWS_PAGE_SIZE),
                    })
                  }
                  disabled={offset === 0}
                >
                  <ChevronLeft aria-hidden="true" className="size-3.5" />
                  Previous
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  onClick={() =>
                    show({ status, offset: offset + WORKFLOWS_PAGE_SIZE })
                  }
                  disabled={offset + WORKFLOWS_PAGE_SIZE >= total}
                >
                  Next
                  <ChevronRight aria-hidden="true" className="size-3.5" />
                </Button>
              </div>
            </nav>
          )}
        </Card>
      )}
    </div>
  );
}
