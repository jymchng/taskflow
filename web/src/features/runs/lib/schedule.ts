import { shortId } from "@/lib/format";
import type { Schedule } from "@/types/api";

/**
 * Human label for a schedule. The console type has `name`, while the admin
 * API returns `task_name`; prefer whichever exists and fall back to the id.
 */
export function scheduleTitle(
  schedule: Pick<Schedule, "id" | "name" | "task" | "task_name"> | undefined | null,
): string | null {
  if (!schedule) return null;
  return (
    schedule.name ||
    schedule.task_name ||
    schedule.task ||
    shortId(schedule.id, 16)
  );
}

/** The API reports `next_fire_at`; the console also knows `next_run_at`. */
export function scheduleNextRunAt(
  schedule: Pick<Schedule, "next_fire_at" | "next_run_at"> | undefined | null,
): string | null {
  return schedule?.next_fire_at ?? schedule?.next_run_at ?? null;
}
