import { ChevronLeft, ChevronRight } from "lucide-react";

import { Button, Select } from "@/components/ui";
import { SUBMISSION_LIMIT_OPTIONS } from "@/features/submissions/useSubmissionFilters";

export interface SubmissionsPaginationProps {
  limit: number;
  offset: number;
  /** Rows on the current page; a full page means Next is probably available. */
  rowCount: number;
  onChange: (patch: { limit?: number; offset?: number }) => void;
}

/**
 * Offset pager for the submission list. The API returns a bare array without
 * a total, so a full page is the signal that there may be more rows.
 */
export function SubmissionsPagination({
  limit,
  offset,
  rowCount,
  onChange,
}: SubmissionsPaginationProps) {
  const page = Math.floor(offset / limit) + 1;
  const hasPrevious = offset > 0;
  const hasNext = rowCount === limit;

  return (
    <nav
      aria-label="Submission pages"
      className="flex flex-wrap items-center justify-between gap-3 border-t border-line px-4 py-2.5"
    >
      <p className="text-xs text-muted" aria-live="polite">
        Page <span data-numeric>{page}</span>
        {rowCount > 0 ? (
          <>
            {" · showing "}
            <span data-numeric>
              {offset + 1}–{offset + rowCount}
            </span>
          </>
        ) : (
          " · no rows"
        )}
      </p>

      <div className="flex flex-wrap items-center gap-2">
        <span className="text-xs text-muted">Page size</span>
        <div className="w-20">
          <Select
            aria-label="Page size"
            className="h-8 text-sm"
            value={String(limit)}
            onChange={(event) =>
              onChange({ limit: Number(event.target.value), offset: 0 })
            }
          >
            {SUBMISSION_LIMIT_OPTIONS.map((option) => (
              <option key={option} value={option}>
                {option}
              </option>
            ))}
          </Select>
        </div>
        <Button
          variant="secondary"
          size="sm"
          onClick={() => onChange({ offset: Math.max(0, offset - limit) })}
          disabled={!hasPrevious}
        >
          <ChevronLeft aria-hidden="true" className="size-3.5" />
          Previous
        </Button>
        <Button
          variant="secondary"
          size="sm"
          onClick={() => onChange({ offset: offset + limit })}
          disabled={!hasNext}
        >
          Next
          <ChevronRight aria-hidden="true" className="size-3.5" />
        </Button>
      </div>
    </nav>
  );
}
