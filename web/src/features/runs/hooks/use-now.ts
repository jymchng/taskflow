import { useEffect, useState } from "react";

/**
 * A clock that re-renders on an interval, so relative timestamps ("2 min ago")
 * and elapsed durations stay honest between polls without a timer per row.
 */
export function useNow(intervalMs = 30_000): number {
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), intervalMs);
    return () => window.clearInterval(timer);
  }, [intervalMs]);

  return now;
}
