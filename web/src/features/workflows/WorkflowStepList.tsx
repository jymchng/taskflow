import type { RefObject } from "react";

import { Meta } from "@/features/runs/components/Meta";
import { WorkflowStatusBadge } from "@/features/workflows/WorkflowStatusBadge";
import { statusLabel } from "@/lib/status";
import type { WorkflowGraphNode } from "@/types/api";

function FanoutMembers({
  members,
}: {
  members: NonNullable<WorkflowGraphNode["fanout"]>;
}) {
  const done = members.filter((member) => member.status === "succeeded").length;
  return (
    <details className="text-sm">
      <summary className="w-fit cursor-pointer rounded-sm text-muted">
        Fan-out: {done} of {members.length} succeeded
      </summary>
      <ul className="mt-2 flex max-h-60 flex-col gap-1.5 overflow-auto">
        {members.map((member, index) => (
          <li key={index} className="flex flex-wrap items-center gap-2">
            <span className="break-all font-mono text-xs text-ink">
              {member.name}
            </span>
            <WorkflowStatusBadge status={member.status} />
          </li>
        ))}
      </ul>
    </details>
  );
}

/** The graph as text: each step with its state, dependencies and error. */
export function WorkflowStepList({
  nodes,
  listRef,
}: {
  nodes: WorkflowGraphNode[];
  /** Lets the graph move focus to an entry; entries follow `nodes` order. */
  listRef: RefObject<HTMLOListElement>;
}) {
  return (
    <ol ref={listRef} className="divide-y divide-line">
      {nodes.map((node) => (
        <li
          key={node.name}
          tabIndex={-1}
          aria-label={`${node.name}: ${statusLabel(node.status)}`}
          className="flex scroll-mt-20 flex-col gap-3 px-4 py-3 -outline-offset-2"
        >
          <div className="flex flex-wrap items-center gap-2">
            <h3 className="min-w-0 break-all text-sm font-medium text-ink">
              {node.name}
            </h3>
            <WorkflowStatusBadge status={node.status} />
          </div>
          <dl className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
            <Meta label="Task" className="break-all">
              {node.task || "Not recorded"}
            </Meta>
            <Meta label="Depends on" className="break-all">
              {node.depends_on?.length ? node.depends_on.join(", ") : "Nothing"}
            </Meta>
            {node.on_failure && (
              <Meta label="On failure">{statusLabel(node.on_failure)}</Meta>
            )}
            {node.wait_for_event && (
              <Meta label="Waits for event" className="break-all">
                {node.wait_for_event}
              </Meta>
            )}
            {node.compensation && (
              <Meta label="Compensation" className="break-all">
                {node.compensation}
                {node.compensation_status &&
                  ` · ${statusLabel(node.compensation_status)}`}
              </Meta>
            )}
          </dl>
          {Boolean(node.fanout?.length) && (
            <FanoutMembers members={node.fanout ?? []} />
          )}
          {node.error && (
            <pre
              tabIndex={0}
              role="region"
              aria-label={`Error from ${node.name}`}
              className="max-h-60 overflow-auto whitespace-pre-wrap break-words rounded-md bg-danger-soft p-3 font-mono text-xs leading-relaxed text-danger"
            >
              {node.error}
            </pre>
          )}
        </li>
      ))}
    </ol>
  );
}
