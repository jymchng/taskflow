import { ArrowLeft, RefreshCw, Workflow } from "lucide-react";
import { useRef } from "react";
import { Link } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Card,
  CardDescription,
  CardHeader,
  CardTitle,
  EmptyState,
  Skeleton,
  Spinner,
  buttonStyles,
} from "@/components/ui";
import { LiveIndicator } from "@/features/runs/components/LiveIndicator";
import { useDocumentVisible } from "@/features/runs/hooks/use-document-visible";
import { isWorkflowActive } from "@/features/workflows/lib/status";
import { useWorkflowGraphQuery } from "@/features/workflows/queries";
import { WorkflowGraphView } from "@/features/workflows/WorkflowGraphView";
import { WorkflowStatusBadge } from "@/features/workflows/WorkflowStatusBadge";
import { WorkflowStepList } from "@/features/workflows/WorkflowStepList";
import { normalizeError } from "@/lib/api";

/** `/workflows/:id` - one execution's step graph and the same data as text. */
export function WorkflowDetail({ workflowId }: { workflowId: string }) {
  const visible = useDocumentVisible();
  const query = useWorkflowGraphQuery(workflowId);
  const stepsRef = useRef<HTMLOListElement>(null);

  const error = query.error ? normalizeError(query.error) : null;
  const notFound = error?.code === "workflow_not_found";
  // A failed poll keeps the last graph on screen, below the error.
  const graph = notFound ? undefined : query.data;

  const focusStep = (index: number) => {
    const entry = stepsRef.current?.children[index];
    if (entry instanceof HTMLElement) entry.focus();
  };

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title={graph ? graph.name || "Unnamed workflow" : "Workflow detail"}
        description={
          graph?.version
            ? `Execution ${workflowId} · definition version ${graph.version}`
            : `Execution ${workflowId}`
        }
        actions={
          <>
            {isWorkflowActive(graph?.status) && (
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
            <Link to="/workflows" className={buttonStyles({ variant: "ghost" })}>
              <ArrowLeft aria-hidden="true" className="size-3.5" />
              All workflows
            </Link>
          </>
        }
      />

      {error && (
        <ErrorState
          error={error}
          title={
            notFound
              ? "Workflow not found"
              : graph
                ? "Couldn't refresh this workflow"
                : "Couldn't load this workflow"
          }
          onRetry={notFound ? undefined : () => void query.refetch()}
        />
      )}

      {query.isLoading && (
        <div
          role="status"
          aria-label="Loading workflow"
          className="flex flex-col gap-5"
        >
          <Skeleton className="h-64 w-full" />
          <Skeleton className="h-44 w-full" />
        </div>
      )}

      {graph && graph.nodes.length === 0 && (
        <EmptyState
          icon={<Workflow aria-hidden="true" className="size-4" />}
          title="No steps recorded"
          description="This workflow execution has no steps to draw."
        />
      )}

      {graph && graph.nodes.length > 0 && (
        <>
          <Card className="overflow-hidden">
            <CardHeader className="border-b border-line pb-3">
              <div className="flex min-w-0 flex-col gap-0.5">
                <CardTitle>Graph</CardTitle>
                <CardDescription>
                  Arrows point from a step to the steps that depend on it.
                  Select a step for its details.
                </CardDescription>
              </div>
              <WorkflowStatusBadge status={graph.status} />
            </CardHeader>
            <WorkflowGraphView graph={graph} onSelect={focusStep} />
          </Card>

          <Card className="overflow-hidden">
            <CardHeader className="border-b border-line pb-3">
              <CardTitle>
                Steps{" "}
                <span className="font-normal text-muted" data-numeric>
                  {graph.nodes.length}
                </span>
              </CardTitle>
            </CardHeader>
            <WorkflowStepList nodes={graph.nodes} listRef={stepsRef} />
          </Card>
        </>
      )}
    </div>
  );
}
