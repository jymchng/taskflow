import { ChevronRight } from "lucide-react";
import { useMemo } from "react";
import { Link, useLocation } from "react-router-dom";

interface Crumb {
  label: string;
  to?: string;
}

function buildCrumbs(pathname: string): Crumb[] {
  if (pathname === "/" || pathname === "") return [{ label: "Overview" }];

  const segments = pathname.split("/").filter(Boolean);
  const trail: Crumb[] = [{ label: "Overview", to: "/" }];

  segments.forEach((segment, index) => {
    const isLast = index === segments.length - 1;
    const parent = segments[index - 1];
    let label = decodeURIComponent(segment);
    let to: string | undefined = isLast
      ? undefined
      : `/${segments.slice(0, index + 1).join("/")}`;

    if (segment === "schedules") {
      label = "Schedules";
    } else if (segment === "runs") {
      label = "Runs";
    } else if (segment === "workflows") {
      label = "Workflows";
    } else if (segment === "submissions") {
      label = "Submissions";
    } else if (segment === "settings") {
      label = "Settings";
    } else if (segment === "new") {
      label = "New schedule";
      to = undefined;
    } else if (parent === "schedules") {
      label = "Schedule detail";
    } else if (parent === "runs") {
      label = "Run detail";
    } else if (parent === "workflows") {
      label = "Workflow detail";
    }

    trail.push({ label, to });
  });

  return trail;
}

/** Location-derived breadcrumb trail; the last crumb is never a link. */
export function Breadcrumbs({ className }: { className?: string }) {
  const { pathname } = useLocation();
  const crumbs = useMemo(() => buildCrumbs(pathname), [pathname]);

  return (
    <nav aria-label="Breadcrumb" className={className}>
      <ol className="flex min-w-0 items-center gap-1 text-sm">
        {crumbs.map((crumb, index) => {
          const isLast = index === crumbs.length - 1;
          return (
            <li key={`${crumb.label}-${index}`} className="flex min-w-0 items-center gap-1">
              {index > 0 && (
                <ChevronRight
                  aria-hidden="true"
                  className="size-3.5 shrink-0 text-subtle"
                />
              )}
              {crumb.to && !isLast ? (
                <Link
                  to={crumb.to}
                  className="truncate rounded-sm text-muted transition-colors hover:text-ink"
                >
                  {crumb.label}
                </Link>
              ) : (
                <span
                  aria-current={isLast ? "page" : undefined}
                  className="truncate font-medium text-ink"
                >
                  {crumb.label}
                </span>
              )}
            </li>
          );
        })}
      </ol>
    </nav>
  );
}
