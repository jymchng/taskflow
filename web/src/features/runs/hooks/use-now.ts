import { useEffect, useReducer } from "react";

/**
 * A clock that re-renders on an interval, so relative timestamps ("2 min ago")
 * and elapsed durations stay honest between polls without a timer per row.
 * It is read on every render, so a poll that reports a task finished seconds
 * ago is not compared with an older tick ("in 4 seconds").
 */
export function useNow(intervalMs = 30_000): number {
  const [, tick] = useReducer((count: number) => count + 1, 0);

  useEffect(() => {
    const timer = window.setInterval(tick, intervalMs);
    return () => window.clearInterval(timer);
  }, [intervalMs]);

  return Date.now();
}
