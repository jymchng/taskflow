import { QueryClient } from "@tanstack/react-query";

/**
 * One query client for the app. Console data is operational, so a short stale
 * window keeps navigation snappy while a single retry hides transient blips;
 * pages that need fresher data set their own refetch interval.
 */
export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
      staleTime: 15_000,
      refetchOnWindowFocus: false,
    },
  },
});
