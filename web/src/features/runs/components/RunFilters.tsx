import { CalendarClock, X } from "lucide-react";
import { Link } from "react-router-dom";

import { Button, Input, Select, Skeleton } from "@/components/ui";
import type { RunsFilterState } from "@/features/runs/hooks/use-runs-filters";
import { scheduleHref } from "@/features/runs/lib/links";
import { RUN_STATUS_OPTIONS } from "@/features/runs/lib/status";
import { shortId } from "@/lib/format";

export interface RunFiltersProps {
  filters: RunsFilterState;
  hasFilters: boolean;
  onChange: (patch: Partial<RunsFilterState>) => void;
  onClear: () => void;
  /** Name of the filtered schedule once GET /api/schedules/{id} resolves. */
  scheduleName?: string | null;
  scheduleLoading?: boolean;
}

/**
 * Filter bar for the run history. Schedule id comes from the URL (deep links
 * from the schedules pages), status goes to the API, text filters the loaded
 * page client-side.
 */
export function RunFilters({
  filters,
  hasFilters,
  onChange,
  onClear,
  scheduleName,
  scheduleLoading = false,
}: RunFiltersProps) {
  return (
    <section
      aria-label="Run filters"
      className="flex flex-col gap-3 rounded-lg border border-line bg-surface px-4 py-3"
    >
      <div className="grid gap-3 sm:grid-cols-[minmax(0,1fr)_11.5rem_auto] sm:items-end">
        <Input
          label="Search"
          type="text"
          value={filters.q}
          onChange={(event) => onChange({ q: event.target.value })}
          placeholder="Task, run id or schedule id"
          autoComplete="off"
          spellCheck={false}
        />
        <Select
          label="Status"
          value={filters.status}
          onChange={(event) => onChange({ status: event.target.value })}
        >
          <option value="">All statuses</option>
          {RUN_STATUS_OPTIONS.map((option) => (
            <option key={option.value} value={option.value}>
              {option.label}
            </option>
          ))}
        </Select>
        {hasFilters && (
          <Button
            variant="ghost"
            onClick={onClear}
            className="justify-self-start"
          >
            <X aria-hidden="true" className="size-3.5" />
            Clear filters
          </Button>
        )}
      </div>

      {filters.scheduleId && (
        <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1 rounded-md bg-surface-2 px-2.5 py-1.5">
          <CalendarClock aria-hidden="true" className="size-3.5 shrink-0 text-subtle" />
          <span className="text-xs text-subtle">Schedule</span>
          {scheduleLoading ? (
            <Skeleton className="h-3.5 w-32" />
          ) : (
            <Link
              to={scheduleHref(filters.scheduleId)}
              className="min-w-0 truncate rounded-sm text-xs font-medium text-ink transition-colors hover:text-accent"
            >
              {scheduleName || shortId(filters.scheduleId, 16)}
            </Link>
          )}
          <span className="font-mono text-2xs text-subtle">
            {shortId(filters.scheduleId, 12)}
          </span>
          <button
            type="button"
            onClick={() => onChange({ scheduleId: "" })}
            aria-label="Clear schedule filter"
            className="ml-auto inline-flex size-6 shrink-0 items-center justify-center rounded-sm text-subtle transition-colors hover:bg-surface-3 hover:text-ink"
          >
            <X aria-hidden="true" className="size-3.5" />
          </button>
        </div>
      )}
    </section>
  );
}
