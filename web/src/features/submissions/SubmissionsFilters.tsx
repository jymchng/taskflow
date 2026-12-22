import { X } from "lucide-react";

import { Button, Select } from "@/components/ui";
import { SUBMISSION_STATUS_OPTIONS } from "@/features/submissions/lib/status";
import {
  SUBMISSION_LIMIT_OPTIONS,
  type SubmissionFilterState,
} from "@/features/submissions/useSubmissionFilters";
import type { RegisteredTask } from "@/types/api";

export interface SubmissionsFiltersProps {
  filters: SubmissionFilterState;
  hasFilters: boolean;
  tasks: RegisteredTask[];
  onChange: (patch: Partial<SubmissionFilterState>) => void;
  onClear: () => void;
}

/**
 * Filter bar for the submission list. Status and task go to the API; the
 * limit control sets the size of the fetched window.
 */
export function SubmissionsFilters({
  filters,
  hasFilters,
  tasks,
  onChange,
  onClear,
}: SubmissionsFiltersProps) {
  const taskOptions = tasks.map((task) => task.name);
  const currentTask = filters.task && !taskOptions.includes(filters.task)
    ? filters.task
    : null;

  return (
    <section
      aria-label="Submission filters"
      className="flex flex-col gap-3 rounded-lg border border-line bg-surface px-4 py-3"
    >
      <div className="grid gap-3 sm:grid-cols-[minmax(0,1fr)_minmax(0,1fr)_9rem_auto] sm:items-end">
        <Select
          label="Status"
          value={filters.status}
          onChange={(event) => onChange({ status: event.target.value })}
        >
          <option value="">All statuses</option>
          {SUBMISSION_STATUS_OPTIONS.map((option) => (
            <option key={option.value} value={option.value}>
              {option.label}
            </option>
          ))}
        </Select>
        <Select
          label="Task"
          value={filters.task}
          onChange={(event) => onChange({ task: event.target.value })}
        >
          <option value="">All tasks</option>
          {currentTask && <option value={currentTask}>{currentTask}</option>}
          {taskOptions.map((name) => (
            <option key={name} value={name}>
              {name}
            </option>
          ))}
        </Select>
        <Select
          label="Limit"
          value={String(filters.limit)}
          onChange={(event) => onChange({ limit: Number(event.target.value) })}
        >
          {SUBMISSION_LIMIT_OPTIONS.map((limit) => (
            <option key={limit} value={limit}>
              {limit}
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
            Clear
          </Button>
        )}
      </div>
    </section>
  );
}
