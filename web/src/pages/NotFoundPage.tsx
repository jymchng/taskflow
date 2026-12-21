import { SearchX } from "lucide-react";
import { Link } from "react-router-dom";

import { PageHeader } from "@/components/layout/PageHeader";
import { EmptyState, buttonStyles } from "@/components/ui";

export function NotFoundPage() {
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Page not found"
        description="That route doesn't exist, or it moved somewhere else."
      />
      <EmptyState
        icon={<SearchX aria-hidden="true" className="size-4" />}
        title="404 - nothing at this address"
        description="Check the URL, or jump back to a known part of the console."
        action={
          <div className="flex flex-wrap items-center justify-center gap-2">
            <Link to="/" className={buttonStyles({ variant: "primary", size: "sm" })}>
              Back to overview
            </Link>
            <Link
              to="/schedules"
              className={buttonStyles({ variant: "secondary", size: "sm" })}
            >
              Schedules
            </Link>
          </div>
        }
        className="py-16"
      />
    </div>
  );
}
