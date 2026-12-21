import { ChevronRight } from "lucide-react";
import { Link } from "react-router-dom";

import { RunStatusBadge } from "@/features/runs/components/RunStatusBadge";
import { runHref, scheduleHref } from "@/features/runs/lib/links";
import { isRunActive, runDurationLabel, runTitle } from "@/features/runs/lib/status";
import { formatDateTime, formatRelative, shortId } from "@/lib/format";
import type { Run } from "@/types/api";
import {
  Table,
  TableBody,
  TableCaption,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui";

export interface RunsTableProps {
  runs: Run[];
  /** Shared clock so relative times stay fresh between polls. */
  now: number;
}

/** Dense history table: the run, its schedule, state, start and duration. */
export function RunsTable({ runs, now }: RunsTableProps) {
  return (
    <Table>
      <TableCaption className="sr-only">
        Run history, newest first. Each run links to its detail page.
      </TableCaption>
      <TableHeader>
        <TableRow className="hover:bg-transparent">
          <TableHead>Run</TableHead>
          <TableHead className="hidden md:table-cell">Schedule</TableHead>
          <TableHead>Status</TableHead>
          <TableHead>Started</TableHead>
          <TableHead className="hidden text-right sm:table-cell">
            Duration
          </TableHead>
          <TableHead className="w-8">
            <span className="sr-only">Open</span>
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {runs.map((run) => {
          const active = isRunActive(run.status);
          return (
            <TableRow key={run.id}>
              <TableCell className="w-full min-w-0 sm:max-w-[20rem]">
                <Link
                  to={runHref(run.id)}
                  className="group flex min-w-0 flex-col gap-0.5 rounded-sm"
                >
                  <span className="truncate text-sm font-medium text-ink transition-colors group-hover:text-accent">
                    {runTitle(run)}
                  </span>
                  <span className="truncate font-mono text-2xs text-subtle">
                    {shortId(run.id, 12)}
                  </span>
                </Link>
              </TableCell>
              <TableCell className="hidden max-w-[12rem] md:table-cell">
                {run.schedule_id ? (
                  <Link
                    to={scheduleHref(run.schedule_id)}
                    className="block truncate rounded-sm font-mono text-xs text-muted transition-colors hover:text-accent"
                    title={run.schedule_id}
                  >
                    {shortId(run.schedule_id, 14)}
                  </Link>
                ) : (
                  <span className="text-xs text-subtle">Manual</span>
                )}
              </TableCell>
              <TableCell>
                <RunStatusBadge status={run.status} />
              </TableCell>
              <TableCell className="whitespace-nowrap">
                {run.started_at ? (
                  <span title={formatDateTime(run.started_at)}>
                    <span className="text-sm text-ink">
                      {formatRelative(run.started_at, now)}
                    </span>
                    <span className="mt-0.5 block text-2xs text-subtle sm:hidden">
                      {runDurationLabel(run, now)}
                    </span>
                  </span>
                ) : (
                  <span className="text-xs text-subtle">
                    {active ? "Waiting" : "Not started"}
                  </span>
                )}
              </TableCell>
              <TableCell
                className="hidden whitespace-nowrap text-right text-sm text-muted sm:table-cell"
                data-numeric
              >
                {runDurationLabel(run, now)}
              </TableCell>
              <TableCell className="hidden sm:table-cell">
                <span
                  aria-hidden="true"
                  className="inline-flex size-6 items-center justify-center text-subtle"
                >
                  <ChevronRight className="size-4" />
                </span>
              </TableCell>
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}
