import { Badge } from "@/components/ui";

export interface LiveIndicatorProps {
  /**
   * `live` while polling an active run, `paused` when the tab is hidden and
   * polling is suspended. Render nothing when the data has settled.
   */
  state: "live" | "paused";
  /** What is active, for the tooltip and screen readers. */
  subject?: string;
  className?: string;
}

/** Quiet "this page is refreshing itself" marker next to the page actions. */
export function LiveIndicator({
  state,
  subject = "run",
  className,
}: LiveIndicatorProps) {
  const live = state === "live";
  return (
    <Badge
      tone={live ? "info" : "neutral"}
      dot
      role="status"
      className={className}
      title={
        live
          ? `A ${subject} is active; this view refreshes every 5 seconds`
          : "Live updates pause while this tab is hidden"
      }
    >
      <span aria-hidden="true">{live ? "Live" : "Paused"}</span>
      <span className="sr-only">
        {live
          ? `Live updates on: a ${subject} is active and this view refreshes every 5 seconds`
          : "Live updates paused while this tab is hidden"}
      </span>
    </Badge>
  );
}
