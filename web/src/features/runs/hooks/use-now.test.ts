import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

import { useNow } from "@/features/runs/hooks/use-now";
import { formatRelative } from "@/lib/format";

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-12-25T10:00:00Z"));
});

afterEach(() => vi.useRealTimers());

it("is current when a poll re-renders between ticks", () => {
  const { result, rerender } = renderHook(() => useNow());

  // A task finishes, and the poll that reports it re-renders the page.
  vi.setSystemTime(new Date("2026-12-25T10:00:09Z"));
  rerender();

  expect(formatRelative("2026-12-25T10:00:04Z", result.current)).toBe(
    "5 seconds ago",
  );
});

it("re-renders on the interval without a poll", () => {
  const { result } = renderHook(() => useNow(30_000));
  const start = result.current;

  act(() => vi.advanceTimersByTime(30_000));

  expect(result.current).toBe(start + 30_000);
});
