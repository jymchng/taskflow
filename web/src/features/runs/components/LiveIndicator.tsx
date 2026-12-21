import { Badge } from "@/components/ui";

export interface LiveIndicatorProps {
  /**
   * `live` while polling an active run, `paused` when the tab is hidden and
   * polling is suspended. Render nothing when the data has settled.
   */
  state: "live" | "paused";
  className?: string;
}

/** Quiet "this page is refreshing itself" marker next to the page actions. */
export function LiveIndicator({ state, className }: LiveIndicatorProps) {
  const live = state === "live";
  return (
    <Badge
      tone={live ? "info" : "neutral"}
      dot
      role="status"
      className={className}
      title={
        live
          ? "A run is active; this view refreshes every 5 seconds"
          : "Live updates pause while this tab is hidden"
      }
    >
      <span aria-hidden="true">{live ? "Live" : "Paused"}</span>
      <span className="sr-only">
        {live
          ? "Live updates on: a run is active and this view refreshes every 5 seconds"
          : "Live updates paused while this tab is hidden"}
      </span>
    </Badge>
  );
}
