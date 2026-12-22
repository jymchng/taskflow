import { describe, expect, it } from "vitest";

import {
  prependRunToPage,
  removeScheduleFromPage,
  updateScheduleInPage,
} from "@/features/schedules/cache";
import type { Run, RunPage, Schedule, SchedulePage } from "@/types/api";

const schedule = (id: string, task = id): Schedule => ({
  id,
  task_name: task,
  trigger: { kind: "interval", seconds: 60 },
  enabled: true,
  status: "active",
});

const page = (ids: string[]): SchedulePage => ({
  data: ids.map((id) => schedule(id)),
  meta: { limit: 50, offset: 0, total: ids.length },
});

const run = (id: string): Run => ({ id, status: "queued" });

const runPage = (ids: string[]): RunPage => ({
  data: ids.map(run),
  meta: { limit: 20, offset: 0, total: ids.length },
});

describe("schedule list cache helpers", () => {
  it("updates only the matching schedule and keeps the envelope", () => {
    const original = page(["a", "b"]);
    const next = updateScheduleInPage(original, "b", (item) => ({
      ...item,
      enabled: false,
      status: "paused",
    }));

    expect(next?.data.map((item) => item.id)).toEqual(["a", "b"]);
    expect(next?.data[0]).toBe(original.data[0]);
    expect(next?.data[1].enabled).toBe(false);
    expect(next?.meta).toEqual(original.meta);
  });

  it("leaves an absent cache untouched", () => {
    expect(updateScheduleInPage(undefined, "a", (item) => item)).toBeUndefined();
  });

  it("removes a schedule and decrements the total", () => {
    const next = removeScheduleFromPage(page(["a", "b", "c"]), "b");
    expect(next?.data.map((item) => item.id)).toEqual(["a", "c"]);
    expect(next?.meta.total).toBe(2);
  });

  it("returns the same page when the id is not cached", () => {
    const original = page(["a"]);
    expect(removeScheduleFromPage(original, "missing")).toBe(original);
  });
});

describe("run list cache helper", () => {
  it("prepends a run, caps the page and bumps the total", () => {
    const next = prependRunToPage(runPage(["r1", "r2"]), run("r0"), 2);
    expect(next?.data.map((item) => item.id)).toEqual(["r0", "r1"]);
    expect(next?.meta.total).toBe(3);
    expect(next?.meta.limit).toBe(20);
  });

  it("leaves an absent cache untouched", () => {
    expect(prependRunToPage(undefined, run("r0"), 20)).toBeUndefined();
  });
});
