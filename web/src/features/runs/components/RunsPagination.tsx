import { ChevronLeft, ChevronRight } from "lucide-react";

import { Button } from "@/components/ui";

export interface RunsPaginationProps {
  page: number;
  pageCount: number;
  pageSize: number;
  /** Runs matching the active filters (after the text filter). */
  total: number;
  /** How many runs were fetched from the API. */
  loaded: number;
  /** Whether the fetched window may hide older runs. */
  truncated: boolean;
  onPageChange: (page: number) => void;
}

/** Client-side paging over the fetched run window, with an honest count. */
export function RunsPagination({
  page,
  pageCount,
  pageSize,
  total,
  loaded,
  truncated,
  onPageChange,
}: RunsPaginationProps) {
  const start = total === 0 ? 0 : (page - 1) * pageSize + 1;
  const end = Math.min(page * pageSize, total);

  return (
    <div className="flex flex-col gap-2 border-t border-line px-4 py-3 sm:flex-row sm:items-center sm:justify-between">
      <p className="text-xs text-muted" aria-live="polite">
        Showing <span data-numeric>{start}–{end}</span> of{" "}
        <span data-numeric>{total}</span> matching runs
        {truncated && (
          <span className="text-subtle"> · newest {loaded} loaded</span>
        )}
      </p>
      {pageCount > 1 && (
        <div className="flex items-center gap-2">
          <Button
            variant="secondary"
            size="sm"
            onClick={() => onPageChange(page - 1)}
            disabled={page <= 1}
            aria-label="Previous page"
          >
            <ChevronLeft aria-hidden="true" className="size-3.5" />
            Previous
          </Button>
          <span className="min-w-[5.5rem] text-center text-xs text-muted">
            Page <span data-numeric>{page}</span> of{" "}
            <span data-numeric>{pageCount}</span>
          </span>
          <Button
            variant="secondary"
            size="sm"
            onClick={() => onPageChange(page + 1)}
            disabled={page >= pageCount}
            aria-label="Next page"
          >
            Next
            <ChevronRight aria-hidden="true" className="size-3.5" />
          </Button>
        </div>
      )}
    </div>
  );
}
