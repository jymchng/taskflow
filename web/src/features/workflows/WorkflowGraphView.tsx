import { useId, useMemo } from "react";

import {
  NODE_HEIGHT,
  NODE_WIDTH,
  layoutGraph,
} from "@/features/workflows/lib/layout";
import { WorkflowStatusBadge } from "@/features/workflows/WorkflowStatusBadge";
import { statusLabel } from "@/lib/status";
import type { WorkflowGraph } from "@/types/api";

export interface WorkflowGraphViewProps {
  graph: WorkflowGraph;
  /** Called with the step's index in `graph.nodes`. */
  onSelect: (index: number) => void;
}

/**
 * The step graph: SVG edges under HTML steps, so names truncate and focus
 * rings work as elsewhere. Every step is a button that jumps to its entry in
 * the step list, which carries the same dependencies as text.
 */
export function WorkflowGraphView({ graph, onSelect }: WorkflowGraphViewProps) {
  const arrowId = useId();
  const layout = useMemo(
    () => layoutGraph(graph.nodes, graph.edges),
    [graph.nodes, graph.edges],
  );

  return (
    <div
      role="group"
      aria-label="Workflow graph"
      className="max-h-[36rem] overflow-auto"
    >
      <div
        className="relative"
        style={{ width: layout.width, height: layout.height }}
      >
        <svg
          aria-hidden="true"
          width={layout.width}
          height={layout.height}
          className="absolute inset-0 text-subtle"
        >
          <defs>
            <marker
              id={arrowId}
              viewBox="0 0 8 8"
              refX="8"
              refY="4"
              markerWidth="7"
              markerHeight="7"
              orient="auto"
            >
              <path d="M 0 0 L 8 4 L 0 8 z" fill="currentColor" />
            </marker>
          </defs>
          {layout.edges.map((edge) => (
            <path
              key={JSON.stringify([edge.from, edge.to])}
              d={edge.path}
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              markerEnd={`url(#${arrowId})`}
            />
          ))}
        </svg>
        {layout.nodes.map(({ node, index, x, y }) => (
          <button
            key={node.name}
            type="button"
            onClick={() => onSelect(index)}
            title={node.name}
            aria-label={`${node.name}: ${statusLabel(node.status)}`}
            className="absolute flex flex-col items-start justify-center gap-1.5 rounded-md border border-line-strong bg-surface px-3 text-left transition-colors hover:bg-surface-2"
            style={{ left: x, top: y, width: NODE_WIDTH, height: NODE_HEIGHT }}
          >
            <span className="w-full truncate text-sm font-medium text-ink">
              {node.name}
            </span>
            <WorkflowStatusBadge status={node.status} />
          </button>
        ))}
      </div>
    </div>
  );
}
