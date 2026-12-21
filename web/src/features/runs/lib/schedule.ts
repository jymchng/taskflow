import { shortId } from "@/lib/format";

/**
 * Human label for a schedule. The admin API identifies schedules by their
 * task name; fall back to the id when it is empty.
 */
export function scheduleTitle(
  schedule: { id: string; task_name?: string } | null | undefined,
): string | null {
  if (!schedule) return null;
  return schedule.task_name || shortId(schedule.id, 16);
}
