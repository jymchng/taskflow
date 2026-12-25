/**
 * API types for the console.
 *
 * Domain shapes are the frontend's canonical reading of the admin API; list
 * envelopes and query parameters are pinned to the backend's OpenAPI
 * document in `@/api/schema` (generated from `web/openapi.json`, see `npm run
 * generate:api`). When the backend contract changes, update the schema and
 * reconcile these types:
 *
 *     python scripts/export_openapi.py
 *     cd web && npm run generate:api
 */

import type { components, paths } from "@/api/schema";

type Schemas = components["schemas"];

export type PageMeta = Schemas["PageMeta"];

/**
 * Paginated list envelopes: the backend pages, the frontend's domain types.
 * `meta` stays pinned to the backend's OpenAPI document.
 */
export interface SchedulePage {
  data: Schedule[];
  meta: PageMeta;
}

export interface RunPage {
  data: Run[];
  meta: PageMeta;
}

/** Query parameters accepted by GET /api/runs. */
export type RunFilters = NonNullable<
  paths["/api/runs"]["get"]["parameters"]["query"]
>;

/** Query parameters accepted by GET /api/schedules. */
export type ScheduleFilters = NonNullable<
  paths["/api/schedules"]["get"]["parameters"]["query"]
>;

/** Trigger shapes accepted by create/update requests. */
export type Trigger =
  | { kind: "cron"; expr: string; timezone: string }
  | { kind: "interval"; seconds: number; fixed_rate?: boolean }
  | { kind: "once"; run_at: string };

export type ScheduleStatus =
  | "active"
  | "paused"
  | "disabled"
  | "completed"
  | "expired";

/** Per-schedule counters persisted by the scheduler. */
export interface ScheduleStats {
  run_count: number;
  last_fire_at?: string | null;
}

/**
 * A persisted schedule as returned by `/api/schedules`. The admin service
 * derives `enabled` from `status === "active"` and exposes `next_fire_at`
 * (the scheduler's `next_run_at`).
 */
export interface Schedule {
  id: string;
  /**
   * Display name. The admin API's schedule payload currently returns
   * `task_name` instead, so consumers should prefer `name` when present and
   * fall back (see the runs feature's scheduleTitle helper).
   */
  name?: string;
  /** Console reading of the task; the API field is `task_name`. */
  task?: string;
  task_name: string;
  trigger: Trigger;
  enabled: boolean;
  status: ScheduleStatus | string;
  /** The API's field is `next_fire_at`; `next_run_at` is the console alias. */
  next_fire_at?: string | null;
  next_run_at?: string | null;
  last_run_at?: string | null;
  runs_total?: number;
  runs_failed?: number;
  queue?: string;
  description?: string | null;
  stats?: ScheduleStats;
  created_at?: string | null;
  updated_at?: string | null;
  /** Why the API can't read the stored task arguments; null when it can. */
  arguments_error?: string | null;
}

export interface ScheduleCreate {
  task_name: string;
  trigger: Trigger;
  args?: unknown[];
  kwargs?: Record<string, unknown>;
  queue?: string | null;
  description?: string | null;
}

/**
 * PATCH accepts the trigger, queue, description and enabled state. The task,
 * args and kwargs are fixed at creation time by the admin service.
 */
export interface ScheduleUpdate {
  trigger?: Trigger;
  queue?: string | null;
  description?: string | null;
  enabled?: boolean;
}

/**
 * Invocation states from the scheduler (`taskflow.core.states.TaskState`).
 * The API returns the raw value, so `Run.status` stays open to unknown states
 * from a newer backend.
 */
export type RunStatus =
  | "pending"
  | "scheduled"
  | "queued"
  | "claimed"
  | "running"
  | "retrying"
  | "succeeded"
  | "failed"
  | "timed_out"
  | "cancelled";

export interface RunError {
  code: string;
  message: string;
}

export interface Run {
  id: string;
  schedule_id?: string | null;
  schedule_name?: string | null;
  task_name?: string;
  status: RunStatus | string;
  scheduled_for?: string | null;
  started_at?: string | null;
  finished_at?: string | null;
  duration_ms?: number | null;
  /**
   * The API returns the last error as a formatted string (taskflow includes
   * the traceback when it has one); structured errors are kept for
   * compatibility with older payloads.
   */
  error?: RunError | string | null;
  queue?: string;
  attempts?: number;
  /** Why the API can't read the stored task arguments; null when it can. */
  arguments_error?: string | null;
}

/**
 * Upcoming fire, from `/api/stats`. The admin service returns
 * `{schedule_id, task_name, next_fire_at}`; the older foundation shape used
 * `schedule_name`, `run_at` and `trigger`, so both readings stay supported.
 */
export interface UpcomingRun {
  schedule_id: string;
  task_name?: string;
  schedule_name?: string;
  next_fire_at?: string;
  run_at?: string;
  trigger?: Trigger;
}

export interface Stats {
  schedules: {
    total: number;
    /** Breakdowns are optional: the service reports `by_status` maps. */
    active?: number;
    paused?: number;
    by_status?: Record<string, number>;
  };
  runs: {
    total: number;
    running?: number;
    succeeded?: number;
    failed?: number;
    by_status?: Record<string, number>;
  };
  /** Current admin service shape. */
  upcoming?: UpcomingRun[];
  /** Foundation shape kept for older payloads. */
  upcoming_runs?: UpcomingRun[];
}

export interface Health {
  status: string;
  version: string;
  scheduler_running: boolean;
  database: string;
  /** Optional: the backend may report where its state lives. */
  data_dir?: string;
}

export interface RegisteredTask {
  name: string;
  description?: string;
  queue?: string;
  schedules?: number;
}

/**
 * The remote submission API's shapes, derived from the regenerated OpenAPI
 * document. A submission is a task invocation: `id` is the submission id and
 * currently equals `invocation_id`; `status` is the same invocation state a
 * run reports (`RunStatus` lists the known values).
 */
export type Submission = Schemas["SubmissionInfo"];

/** Body accepted by POST /api/submissions. Only `task_name` is required. */
export type SubmissionCreate = Schemas["SubmissionCreate"];

/** Query parameters accepted by GET /api/submissions (status, task, limit, offset). */
export type SubmissionFilters = NonNullable<
  paths["/api/submissions"]["get"]["parameters"]["query"]
>;

/** One workflow execution in the list (`GET /api/workflows`). */
export type WorkflowInfo = Schemas["WorkflowInfo"];

export type WorkflowPage = Schemas["WorkflowPage"];

/** One execution's DAG: steps with their state, and dependency edges. */
export type WorkflowGraph = Schemas["WorkflowGraphInfo"];
export type WorkflowGraphNode = Schemas["WorkflowGraphNode"];
export type WorkflowGraphEdge = Schemas["WorkflowGraphEdge"];

/** Query parameters accepted by GET /api/workflows (status, limit, offset). */
export type WorkflowFilters = NonNullable<
  paths["/api/workflows"]["get"]["parameters"]["query"]
>;

export interface ApiErrorShape {
  code: string;
  message: string;
  hint?: string | null;
  /** The request was refused until a valid API token is saved in Settings. */
  needsToken?: boolean;
}
