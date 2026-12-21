/**
 * Shared response types for the taskflow admin API.
 *
 * The endpoint surface and the error envelope are fixed by the shared
 * contract. Success payloads are not pinned field-by-field there, so this file
 * is the frontend's canonical reading of them. Keep it in one place and
 * coordinate shape changes with the backend service rather than widening
 * types ad hoc in components.
 */

export type Trigger =
  | { kind: "cron"; expr: string; timezone: string }
  | { kind: "interval"; seconds: number }
  | { kind: "once"; run_at: string };

export type ScheduleStatus = "active" | "paused" | "disabled" | "expired";

export interface Schedule {
  id: string;
  name: string;
  task: string;
  trigger: Trigger;
  status: ScheduleStatus | string;
  next_run_at?: string | null;
  last_run_at?: string | null;
  runs_total?: number;
  runs_failed?: number;
  created_at: string;
  updated_at?: string;
}

export interface ScheduleCreate {
  name: string;
  task: string;
  trigger: Trigger;
  enabled?: boolean;
}

export type ScheduleUpdate = Partial<Omit<ScheduleCreate, "task">> & {
  task?: string;
};

export type RunStatus =
  | "queued"
  | "running"
  | "succeeded"
  | "failed"
  | "cancelled";

export interface RunError {
  code: string;
  message: string;
}

export interface Run {
  id: string;
  schedule_id: string | null;
  schedule_name?: string | null;
  task_name?: string;
  status: RunStatus | string;
  scheduled_for?: string | null;
  started_at?: string | null;
  finished_at?: string | null;
  duration_ms?: number | null;
  error?: RunError | string | null;
}

export interface UpcomingRun {
  schedule_id: string;
  schedule_name: string;
  run_at: string;
  trigger?: Trigger;
}

export interface Stats {
  schedules: {
    total: number;
    active: number;
    paused: number;
  };
  runs: {
    total: number;
    running: number;
    succeeded: number;
    failed: number;
  };
  upcoming_runs: UpcomingRun[];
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

export interface RunFilters {
  schedule_id?: string;
  status?: string;
  limit?: number;
}

export interface ApiErrorShape {
  code: string;
  message: string;
  hint?: string;
}
