import { useMutation, useQueryClient } from "@tanstack/react-query";

import { useToast } from "@/components/ui";
import { isSubmissionCancellable } from "@/features/submissions/lib/status";
import { api, normalizeError } from "@/lib/api";
import { shortId } from "@/lib/format";
import { queryKeys } from "@/lib/queries";
import type { Submission, SubmissionCreate } from "@/types/api";

/** Caches that hold a list of submissions (not the per-id detail object). */
const listCache = {
  queryKey: ["submissions"] as const,
  predicate: (query: { state: { data: unknown } }) =>
    Array.isArray(query.state.data),
};

function updateListCaches(
  queryClient: ReturnType<typeof useQueryClient>,
  id: string,
  updater: (submission: Submission) => Submission,
) {
  queryClient.setQueriesData<Submission[]>(listCache, (current) =>
    current?.map((item) => (item.id === id ? updater(item) : item)),
  );
}

function snapshotLists(queryClient: ReturnType<typeof useQueryClient>) {
  return queryClient.getQueriesData<Submission[]>(listCache);
}

function restoreLists(
  queryClient: ReturnType<typeof useQueryClient>,
  snapshot: Array<[readonly unknown[], Submission[] | undefined]>,
) {
  for (const [key, data] of snapshot) {
    queryClient.setQueryData(key, data);
  }
}

/** Submit a task, then surface the created submission through a callback. */
export function useSubmitTask(options: {
  onSubmitted?: (submission: Submission) => void;
} = {}) {
  const queryClient = useQueryClient();
  const { toast } = useToast();

  return useMutation({
    mutationFn: (input: SubmissionCreate) => api.submissions.submit(input),
    onSuccess: (submission) => {
      queryClient.setQueryData(
        queryKeys.submission(submission.id),
        submission,
      );
      void queryClient.invalidateQueries({
        queryKey: ["submissions"],
        predicate: (query) => Array.isArray(query.state.data),
      });
      toast({
        variant: "success",
        title: "Task submitted",
        description: `${submission.task_name} queued as ${shortId(submission.id, 12)}.`,
      });
      options.onSubmitted?.(submission);
    },
    onError: (error) => {
      toast({
        variant: "error",
        title: "Couldn't submit the task",
        description: normalizeError(error).message,
      });
    },
  });
}

/**
 * Cancel one submission with an optimistic status flip. The cache is restored
 * on failure, so a 409 (already running or terminal) leaves the true state in
 * place and explains itself in a toast.
 */
export function useCancelSubmission(options: {
  onCancelled?: (submission: Submission) => void;
} = {}) {
  const queryClient = useQueryClient();
  const { toast } = useToast();

  return useMutation({
    mutationFn: (submission: Submission) =>
      api.submissions.cancel(submission.id),
    onMutate: async (submission) => {
      if (!isSubmissionCancellable(submission.status)) return undefined;

      await queryClient.cancelQueries({ queryKey: listCache.queryKey });
      await queryClient.cancelQueries({
        queryKey: queryKeys.submission(submission.id),
      });
      const lists = snapshotLists(queryClient);
      const detail = queryClient.getQueryData<Submission>(
        queryKeys.submission(submission.id),
      );

      updateListCaches(queryClient, submission.id, (item) => ({
        ...item,
        status: "cancelled",
      }));
      queryClient.setQueryData<Submission>(
        queryKeys.submission(submission.id),
        (current) => (current ? { ...current, status: "cancelled" } : current),
      );

      return { lists, detail };
    },
    onError: (error, submission, context) => {
      if (context) {
        restoreLists(queryClient, context.lists);
        if (context.detail !== undefined) {
          queryClient.setQueryData(
            queryKeys.submission(submission.id),
            context.detail,
          );
        }
      }
      const normalized = normalizeError(error);
      toast({
        variant: "error",
        title:
          normalized.code === "not_cancellable"
            ? "This submission can no longer be cancelled"
            : "Couldn't cancel the submission",
        description: normalized.hint
          ? `${normalized.message} ${normalized.hint}`
          : normalized.message,
      });
      void queryClient.invalidateQueries({ queryKey: listCache.queryKey });
      void queryClient.invalidateQueries({
        queryKey: queryKeys.submission(submission.id),
      });
    },
    onSuccess: (submission) => {
      updateListCaches(queryClient, submission.id, () => submission);
      queryClient.setQueryData(
        queryKeys.submission(submission.id),
        submission,
      );
      toast({
        title:
          submission.status === "cancelled"
            ? "Submission cancelled"
            : "Asked to stop",
        description: `${submission.task_name} · ${shortId(submission.id, 12)}`,
      });
      options.onCancelled?.(submission);
    },
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: listCache.queryKey });
    },
  });
}
