import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ArrowLeft, Plus } from "lucide-react";
import { useState, type FormEvent } from "react";
import { Link, useNavigate } from "react-router-dom";

import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  EmptyState,
  Input,
  Select,
  Skeleton,
  Spinner,
  buttonStyles,
  useToast,
} from "@/components/ui";
import { api, normalizeError } from "@/lib/api";
import { useKeepDraft, useKeptDraft } from "@/lib/kept-draft";
import { queryKeys, useTasks } from "@/lib/queries";
import type { ApiErrorShape, ScheduleCreate } from "@/types/api";
import { JsonField } from "@/features/schedules/JsonField";
import { TriggerEditor } from "@/features/schedules/TriggerEditor";
import { focusFirstInvalid } from "@/features/schedules/focus";
import { parseJsonField } from "@/features/schedules/json";
import { useDirtyGuard } from "@/features/schedules/useDirtyGuard";
import {
  defaultCronDraft,
  draftToTrigger,
  type TriggerDraft,
  type TriggerErrors,
} from "@/features/schedules/trigger";

interface FormErrors {
  task?: string;
  trigger?: TriggerErrors;
  args?: string;
  kwargs?: string;
}

/** Everything the user can enter, as kept while they add an API token. */
interface FormDraft {
  taskName: string;
  trigger: TriggerDraft;
  args: string;
  kwargs: string;
  queue: string;
  description: string;
}

function emptyDraft(): FormDraft {
  return {
    taskName: "",
    trigger: defaultCronDraft(),
    args: "[]",
    kwargs: "{}",
    queue: "",
    description: "",
  };
}

function hasTriggerErrors(errors?: TriggerErrors): boolean {
  return Boolean(
    errors && (errors.expr || errors.timezone || errors.interval || errors.runAt),
  );
}

export function ScheduleCreatePage() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { toast } = useToast();
  const tasksQuery = useTasks();
  const tasks = tasksQuery.data ?? [];

  const [initial] = useState(emptyDraft);
  const start = useKeptDraft<FormDraft>("schedule-new") ?? initial;
  const [taskName, setTaskName] = useState(start.taskName);
  const [triggerDraft, setTriggerDraft] = useState(start.trigger);
  const [argsText, setArgsText] = useState(start.args);
  const [kwargsText, setKwargsText] = useState(start.kwargs);
  const [queue, setQueue] = useState(start.queue);
  const [description, setDescription] = useState(start.description);
  const [errors, setErrors] = useState<FormErrors>({});
  const [formError, setFormError] = useState<ApiErrorShape | null>(null);
  const [showSummary, setShowSummary] = useState(false);

  const draft: FormDraft = {
    taskName,
    trigger: triggerDraft,
    args: argsText,
    kwargs: kwargsText,
    queue,
    description,
  };
  const dirty = JSON.stringify(draft) !== JSON.stringify(initial);

  const { confirmDiscard } = useDirtyGuard(dirty);
  useKeepDraft("schedule-new", draft, dirty);

  const selectedTask = tasks.find((task) => task.name === taskName);

  const create = useMutation({
    mutationFn: (input: ScheduleCreate) => api.schedules.create(input),
    onSuccess: (schedule) => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.schedules() });
      void queryClient.invalidateQueries({ queryKey: queryKeys.stats });
      toast({
        variant: "success",
        title: "Schedule created",
        description: `${schedule.task_name} is on the scheduler.`,
      });
      navigate(`/schedules/${encodeURIComponent(schedule.id)}`);
    },
    onError: (error) => setFormError(normalizeError(error)),
  });

  const validate = () => {
    const next: FormErrors = {};
    if (!taskName) next.task = "Choose a task.";

    const triggerResult = draftToTrigger(triggerDraft);
    if (!triggerResult.trigger) next.trigger = triggerResult.errors;

    const args = parseJsonField(argsText, "array");
    if (args.error) next.args = args.error;
    const kwargs = parseJsonField(kwargsText, "object");
    if (kwargs.error) next.kwargs = kwargs.error;

    setErrors(next);
    const invalid =
      Boolean(next.task) ||
      Boolean(next.args) ||
      Boolean(next.kwargs) ||
      hasTriggerErrors(next.trigger);
    setShowSummary(invalid);
    return {
      invalid,
      trigger: triggerResult.trigger,
      args: args.value as unknown[] | undefined,
      kwargs: kwargs.value as Record<string, unknown> | undefined,
    };
  };

  const onSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setFormError(null);
    const result = validate();
    if (result.invalid || !result.trigger) {
      focusFirstInvalid();
      return;
    }
    create.mutate({
      task_name: taskName,
      trigger: result.trigger,
      args: result.args ?? [],
      kwargs: result.kwargs ?? {},
      queue: queue.trim() || null,
      description: description.trim() || null,
    });
  };

  const cancel = () => {
    if (confirmDiscard()) navigate("/schedules");
  };

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="New schedule"
        description="Pick a registered task, describe when it should run and put it on the scheduler."
        actions={
          <Link
            to="/schedules"
            className={buttonStyles({ variant: "secondary" })}
          >
            <ArrowLeft aria-hidden="true" className="size-4" />
            Back to schedules
          </Link>
        }
      />

      <form onSubmit={onSubmit} noValidate className="flex flex-col gap-5">
        {formError && (
          <ErrorState
            takeFocus
            title="Couldn't create the schedule"
            error={formError}
          />
        )}
        {showSummary && (
          <div
            role="alert"
            className="rounded-lg border border-danger/25 bg-danger-soft px-4 py-3 text-sm text-danger"
          >
            Fix the highlighted fields below, then create the schedule again.
          </div>
        )}

        <div className="grid gap-5 lg:grid-cols-[minmax(0,1.15fr)_minmax(0,0.85fr)] lg:items-start">
          <div className="flex min-w-0 flex-col gap-5">
            <Card>
              <CardHeader>
                <div className="flex flex-col gap-0.5">
                  <CardTitle as="h2">Task</CardTitle>
                  <CardDescription>
                    The registered task this schedule invokes.
                  </CardDescription>
                </div>
              </CardHeader>
              <CardContent className="flex flex-col gap-3">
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
                    description="Register tasks on the backend before creating a schedule."
                  />
                ) : (
                  <>
                    <Select
                      id="schedule-task"
                      label="Task"
                      value={taskName}
                      onChange={(event) => {
                        setTaskName(event.target.value);
                        setErrors((current) => ({
                          ...current,
                          task: undefined,
                        }));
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
                      <p className="text-xs text-muted">
                        {selectedTask.description}
                      </p>
                    )}
                  </>
                )}
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <div className="flex flex-col gap-0.5">
                  <CardTitle as="h2">Trigger</CardTitle>
                  <CardDescription>
                    Cron, a fixed interval or a single future run.
                  </CardDescription>
                </div>
              </CardHeader>
              <CardContent>
                <TriggerEditor
                  idPrefix="schedule-trigger"
                  value={triggerDraft}
                  onChange={(draft) => {
                    setTriggerDraft(draft);
                    setErrors((current) => ({
                      ...current,
                      trigger: undefined,
                    }));
                  }}
                  errors={errors.trigger}
                />
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <div className="flex flex-col gap-0.5">
                  <CardTitle as="h2">Payload</CardTitle>
                  <CardDescription>
                    Arguments stored with the schedule. They are fixed once it
                    exists; the trigger, queue and description stay editable.
                  </CardDescription>
                </div>
              </CardHeader>
              <CardContent className="flex flex-col gap-4">
                <JsonField
                  id="schedule-args"
                  label="Args"
                  value={argsText}
                  onChange={(value) => {
                    setArgsText(value);
                    setErrors((current) => ({
                      ...current,
                      args: undefined,
                    }));
                  }}
                  error={errors.args}
                  hint={'A JSON array of positional arguments, e.g. ["report.csv", 3].'}
                  placeholder="[]"
                  rows={4}
                />
                <JsonField
                  id="schedule-kwargs"
                  label="Kwargs"
                  value={kwargsText}
                  onChange={(value) => {
                    setKwargsText(value);
                    setErrors((current) => ({
                      ...current,
                      kwargs: undefined,
                    }));
                  }}
                  error={errors.kwargs}
                  hint={'A JSON object of keyword arguments, e.g. {"region": "eu"}.'}
                  placeholder="{}"
                  rows={4}
                />
              </CardContent>
            </Card>
          </div>

          <div className="flex min-w-0 flex-col gap-5">
            <Card>
              <CardHeader>
                <div className="flex flex-col gap-0.5">
                  <CardTitle as="h2">Delivery</CardTitle>
                  <CardDescription>
                    Where the run goes and what it is for.
                  </CardDescription>
                </div>
              </CardHeader>
              <CardContent className="flex flex-col gap-4">
                <Input
                  id="schedule-queue"
                  label="Queue"
                  value={queue}
                  onChange={(event) => setQueue(event.target.value)}
                  placeholder={selectedTask?.queue ?? "default"}
                  hint={
                    selectedTask?.queue
                      ? `Leave empty for the scheduler default. ${selectedTask.name} is registered on the ${selectedTask.queue} queue.`
                      : "Leave empty for the scheduler default queue."
                  }
                  autoComplete="off"
                />
                <Input
                  id="schedule-description"
                  label="Description"
                  value={description}
                  onChange={(event) => setDescription(event.target.value)}
                  placeholder="What this schedule is for (optional)"
                  hint="Shown on the schedule detail page."
                  autoComplete="off"
                />
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <div className="flex flex-col gap-0.5">
                  <CardTitle as="h2">Before you create it</CardTitle>
                  <CardDescription>
                    A few facts about what happens next.
                  </CardDescription>
                </div>
              </CardHeader>
              <CardContent>
                <ul className="flex flex-col gap-2 text-sm text-muted">
                  <li className="flex gap-2">
                    <span aria-hidden="true" className="text-subtle">
                      1.
                    </span>
                    The backend validates the task, trigger and payload.
                  </li>
                  <li className="flex gap-2">
                    <span aria-hidden="true" className="text-subtle">
                      2.
                    </span>
                    A persisted schedule is created and the scheduler computes
                    its next fire.
                  </li>
                  <li className="flex gap-2">
                    <span aria-hidden="true" className="text-subtle">
                      3.
                    </span>
                    You land on the detail page, where you can pause, run it now
                    or edit the trigger.
                  </li>
                </ul>
              </CardContent>
            </Card>
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-4">
          <p className="text-xs text-subtle">
            {dirty ? "Unsaved changes" : "Nothing changed yet"}
          </p>
          <div className="flex items-center gap-2">
            <Button variant="secondary" onClick={cancel}>
              Cancel
            </Button>
            <Button
              type="submit"
              disabled={create.isPending || tasks.length === 0}
            >
              {create.isPending ? (
                <Spinner size="sm" />
              ) : (
                <Plus aria-hidden="true" className="size-4" />
              )}
              Create schedule
            </Button>
          </div>
        </div>
      </form>
    </div>
  );
}
