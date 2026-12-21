/**
 * API types derived from the backend's OpenAPI document.
 *
 * `@/api/schema` is generated from `web/openapi.json` (see `npm run
 * generate:api`); do not hand-write response shapes here. When the backend
 * contract changes, re-export the schema and regenerate:
 *
 *     python scripts/export_openapi.py
 *     cd web && npm run generate:api
 */

import type { components, paths } from "@/api/schema";

type Schemas = components["schemas"];

export type Health = Schemas["HealthInfo"];
export type RegisteredTask = Schemas["TaskInfo"];
export type Schedule = Schemas["ScheduleInfo"];
export type ScheduleCreate = Schemas["ScheduleCreate"];
export type ScheduleUpdate = Schemas["SchedulePatch"];
export type Run = Schemas["RunInfo"];
export type Stats = Schemas["StatsInfo"];
export type SchedulePage = Schemas["SchedulePage"];
export type RunPage = Schemas["RunPage"];
export type PageMeta = Schemas["PageMeta"];
export type ApiErrorShape = Schemas["ErrorDetail"];

/** Trigger shapes accepted by create/update requests. */
export type Trigger =
  | Schemas["CronTriggerIn"]
  | Schemas["IntervalTriggerIn"]
  | Schemas["OnceTriggerIn"];

/** Query parameters accepted by GET /api/runs. */
export type RunFilters = NonNullable<
  paths["/api/runs"]["get"]["parameters"]["query"]
>;

/** Query parameters accepted by GET /api/schedules. */
export type ScheduleFilters = NonNullable<
  paths["/api/schedules"]["get"]["parameters"]["query"]
>;
