import { Send } from "lucide-react";
import { useState, type FormEvent } from "react";

import { ErrorState } from "@/components/common/ErrorState";
import {
  Button,
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
  EmptyState,
  Input,
  Select,
  Skeleton,
  Spinner,
} from "@/components/ui";
import { CopyButton } from "@/features/runs/components/CopyButton";
import { JsonField } from "@/features/schedules/JsonField";
import { focusFirstInvalid } from "@/features/schedules/focus";
import { parseJsonField } from "@/features/schedules/json";
import { SubmissionStatusBadge } from "@/features/submissions/SubmissionStatusBadge";
import { useSubmitTask } from "@/features/submissions/useSubmissionMutations";
import { normalizeError } from "@/lib/api";
import { formatDateTime } from "@/lib/format";
import { useKeepDraft, useKeptDraft } from "@/lib/kept-draft";
import { useTasks } from "@/lib/queries";
import type { Submission, SubmissionCreate } from "@/types/api";

interface FormErrors {
  task?: string;
  args?: string;
  kwargs?: string;
  priority?: string;
  delay?: string;
  idempotencyKey?: string;
}

export interface SubmissionFormProps {
  /** Open the detail dialog for a freshly created submission. */
  onView?: (id: string) => void;
}

const EMPTY_FORM = {
  taskName: "",
  argsText: "[]",
  kwargsText: "{}",
  queue: "",
  priority: "",
  delay: "",
  idempotencyKey: "",
};

/**
 * Submit form for remote task execution. The task picker comes from
 * `GET /api/tasks`; args/kwargs are validated as JSON before the request so a
 * typo surfaces inline instead of as a 422.
 */
export function SubmissionForm({ onView }: SubmissionFormProps) {
  const tasksQuery = useTasks();
  const tasks = tasksQuery.data ?? [];

  const start = useKeptDraft<typeof EMPTY_FORM>("submission") ?? EMPTY_FORM;
  const [taskName, setTaskName] = useState(start.taskName);
  const [argsText, setArgsText] = useState(start.argsText);
  const [kwargsText, setKwargsText] = useState(start.kwargsText);
  const [queue, setQueue] = useState(start.queue);
  const [priority, setPriority] = useState(start.priority);
  const [delay, setDelay] = useState(start.delay);
  const [idempotencyKey, setIdempotencyKey] = useState(start.idempotencyKey);
  useKeepDraft("submission", {
    taskName,
    argsText,
    kwargsText,
    queue,
    priority,
    delay,
    idempotencyKey,
  });
  const [errors, setErrors] = useState<FormErrors>({});
  const [created, setCreated] = useState<Submission | null>(null);

  const submit = useSubmitTask({ onSubmitted: setCreated });
  const selectedTask = tasks.find((task) => task.name === taskName);

  const clearError = (key: keyof FormErrors) =>
    setErrors((current) => ({ ...current, [key]: undefined }));

  const validate = () => {
    const next: FormErrors = {};
    if (!taskName) next.task = "Choose a task.";

    const args = parseJsonField(argsText, "array");
    if (args.error) next.args = args.error;
    const kwargs = parseJsonField(kwargsText, "object");
    if (kwargs.error) next.kwargs = kwargs.error;

    const priorityText = priority.trim();
    if (priorityText) {
      const value = Number(priorityText);
      if (!Number.isInteger(value)) next.priority = "Priority must be a whole number.";
    }

    const delayText = delay.trim();
    if (delayText) {
      const value = Number(delayText);
      if (!Number.isFinite(value) || value < 0) {
        next.delay = "Delay must be zero or more seconds.";
      }
    }

    if (idempotencyKey && !idempotencyKey.trim()) {
      next.idempotencyKey = "An idempotency key cannot be blank.";
    }

    setErrors(next);
    return {
      invalid: Object.values(next).some(Boolean),
      args: args.value as unknown[] | undefined,
      kwargs: kwargs.value as Record<string, unknown> | undefined,
    };
  };

  const onSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setCreated(null);
    const result = validate();
    if (result.invalid) {
      focusFirstInvalid();
      return;
    }

    const input: SubmissionCreate = {
      task_name: taskName,
      args: result.args ?? [],
      kwargs: result.kwargs ?? {},
    };
    if (queue.trim()) input.queue = queue.trim();
    if (priority.trim()) input.priority = Number(priority);
    if (delay.trim()) input.delay = Number(delay);
    if (idempotencyKey.trim()) input.idempotency_key = idempotencyKey.trim();

    submit.mutate(input, {
      onSuccess: () => {
        // A replay would deduplicate on the same key; clear it for the next one.
        setIdempotencyKey("");
      },
    });
  };

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle as="h2">Submit a task</CardTitle>
          <CardDescription>
            Queue a registered task for remote execution. Only the task is
            required; arguments are validated against its signature by the API.
          </CardDescription>
        </div>
      </CardHeader>
      <form onSubmit={onSubmit} noValidate>
        <CardContent className="flex flex-col gap-4">
          {submit.error && (
            <ErrorState
              key={submit.submittedAt}
              compact
              takeFocus
              title="Couldn't submit the task"
              error={normalizeError(submit.error)}
            />
          )}

          {created && (
            <div
              role="status"
              className="flex flex-col gap-2 rounded-lg border border-success/25 bg-success-soft px-3 py-2.5"
            >
              <div className="flex flex-wrap items-center gap-2">
                <SubmissionStatusBadge status={created.status} />
                <span className="text-sm font-medium text-ink">
                  {created.task_name}
                </span>
                <span className="text-xs text-muted">
                  submitted {formatDateTime(created.submitted_at)}
                </span>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-xs text-muted">Submission</span>
                <code className="min-w-0 break-all font-mono text-xs text-ink">
                  {created.id}
                </code>
                <CopyButton value={created.id} label="Submission ID" />
                {onView && (
                  <Button
                    size="sm"
                    variant="secondary"
                    onClick={() => onView(created.id)}
                  >
                    View details
                  </Button>
                )}
              </div>
            </div>
          )}

          <div className="grid gap-4 sm:grid-cols-2">
            <div className="sm:col-span-2">
              {tasksQuery.isLoading ? (
                <Skeleton className="h-9 w-full" />
              ) : tasksQuery.error ? (
                <ErrorState
                  compact
                  error={normalizeError(tasksQuery.error)}
                  onRetry={() => void tasksQuery.refetch()}
                />
              ) : tasks.length === 0 ? (
                <EmptyState
                  title="No registered tasks"
                  description="Register tasks on the backend before submitting one."
                />
              ) : (
                <>
                  <Select
                    id="submission-task"
                    label="Task"
                    value={taskName}
                    onChange={(event) => {
                      setTaskName(event.target.value);
                      clearError("task");
                    }}
                    error={errors.task}
                  >
                    <option value="">Choose a task…</option>
                    {tasks.map((task) => (
                      <option key={task.name} value={task.name}>
                        {task.name}
                      </option>
                    ))}
                  </Select>
                  {selectedTask?.description && (
                    <p className="mt-1.5 text-xs text-muted">
                      {selectedTask.description}
                    </p>
                  )}
                </>
              )}
            </div>

            <Input
              id="submission-queue"
              label="Queue"
              value={queue}
              onChange={(event) => setQueue(event.target.value)}
              placeholder={selectedTask?.queue ?? "default"}
              hint="Leave empty for the scheduler default."
              autoComplete="off"
            />
            <Input
              id="submission-priority"
              label="Priority"
              type="number"
              step={1}
              value={priority}
              onChange={(event) => {
                setPriority(event.target.value);
                clearError("priority");
              }}
              error={errors.priority}
              placeholder="0"
              hint="Higher runs first, per the queue backend."
            />
            <Input
              id="submission-delay"
              label="Delay (seconds)"
              type="number"
              min={0}
              step="any"
              value={delay}
              onChange={(event) => {
                setDelay(event.target.value);
                clearError("delay");
              }}
              error={errors.delay}
              placeholder="0"
              hint="Wait before the invocation becomes ready."
            />
            <Input
              id="submission-idempotency"
              label="Idempotency key"
              value={idempotencyKey}
              onChange={(event) => {
                setIdempotencyKey(event.target.value);
                clearError("idempotencyKey");
              }}
              error={errors.idempotencyKey}
              placeholder="e.g. nightly-2026-12-22"
              hint="Replaying the same key returns the original submission."
              autoComplete="off"
            />
          </div>

          <div className="grid gap-4 sm:grid-cols-2">
            <JsonField
              id="submission-args"
              label="Args"
              value={argsText}
              onChange={(value) => {
                setArgsText(value);
                clearError("args");
              }}
              error={errors.args}
              hint={'A JSON array, e.g. ["report.csv", 3].'}
              placeholder="[]"
              rows={5}
            />
            <JsonField
              id="submission-kwargs"
              label="Kwargs"
              value={kwargsText}
              onChange={(value) => {
                setKwargsText(value);
                clearError("kwargs");
              }}
              error={errors.kwargs}
              hint={'A JSON object, e.g. {"region": "eu"}.'}
              placeholder="{}"
              rows={5}
            />
          </div>
        </CardContent>

        <CardFooter className="justify-between border-t border-line pt-4">
          <p className="text-xs text-subtle">
            {taskName
              ? `Submitting ${taskName}`
              : "Nothing submitted yet"}
          </p>
          <Button
            type="submit"
            disabled={submit.isPending || tasks.length === 0}
          >
            {submit.isPending ? (
              <Spinner size="sm" />
            ) : (
              <Send aria-hidden="true" className="size-4" />
            )}
            Submit
          </Button>
        </CardFooter>
      </form>
    </Card>
  );
}
