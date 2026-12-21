import { describe, expect, it } from "vitest";

import {
  RUN_STATUS_OPTIONS,
  runStatusTone,
} from "@/features/runs/lib/status";
import { statusLabel, TONE_DOT, toneForStatus } from "@/lib/status";

/**
 * The shared status map is a lookup table: a typo or a dropped entry silently
 * falls back to neutral, so pin every entry instead of sampling a few.
 */
const SHARED_STATUS_TONES = {
  active: "success",
  enabled: "success",
  running: "info",
  queued: "warning",
  paused: "warning",
  pending: "warning",
  succeeded: "success",
  success: "success",
  completed: "success",
  failed: "danger",
  error: "danger",
  cancelled: "neutral",
  disabled: "neutral",
  expired: "neutral",
  deleted: "neutral",
  healthy: "success",
  ok: "success",
  degraded: "warning",
  unhealthy: "danger",
  down: "danger",
} as const;

/** Every run status in the filter list, with the tone the badge must use. */
const RUN_STATUS_TONES = {
  pending: "warning",
  scheduled: "neutral",
  queued: "warning",
  claimed: "info",
  running: "info",
  retrying: "warning",
  succeeded: "success",
  failed: "danger",
  timed_out: "danger",
  cancelled: "neutral",
} as const;

describe("toneForStatus", () => {
  it.each(Object.entries(SHARED_STATUS_TONES))(
    "maps %s to the %s tone",
    (status, tone) => {
      expect(toneForStatus(status)).toBe(tone);
    },
  );

  it("matches case-insensitively", () => {
    expect(toneForStatus("RUNNING")).toBe("info");
    expect(toneForStatus("Failed")).toBe("danger");
    expect(toneForStatus("CANCELLED")).toBe("neutral");
  });

  it("is neutral for missing, empty or unknown statuses", () => {
    expect(toneForStatus()).toBe("neutral");
    expect(toneForStatus(null)).toBe("neutral");
    expect(toneForStatus("")).toBe("neutral");
    expect(toneForStatus("not-a-real-status")).toBe("neutral");
  });
});

describe("TONE_DOT", () => {
  it("has a dot class for every tone", () => {
    for (const tone of [
      "neutral",
      "accent",
      "success",
      "warning",
      "danger",
      "info",
    ] as const) {
      expect(TONE_DOT[tone]).toMatch(/^bg-/);
    }
  });
});

describe("statusLabel", () => {
  it("title-cases statuses and keeps unknown values readable", () => {
    expect(statusLabel("running")).toBe("Running");
    expect(statusLabel("timed_out")).toBe("Timed Out");
    expect(statusLabel("run-now")).toBe("Run Now");
    expect(statusLabel("cancelled")).toBe("Cancelled");
  });

  it("falls back to Unknown when there is no status", () => {
    expect(statusLabel()).toBe("Unknown");
    expect(statusLabel(null)).toBe("Unknown");
    expect(statusLabel("")).toBe("Unknown");
  });
});

describe("runStatusTone", () => {
  it("covers every run status option", () => {
    expect(RUN_STATUS_OPTIONS.map((option) => option.value).sort()).toEqual(
      Object.keys(RUN_STATUS_TONES).sort(),
    );
  });

  it.each(Object.entries(RUN_STATUS_TONES))(
    "maps the %s run status to the %s tone",
    (status, tone) => {
      expect(runStatusTone(status)).toBe(tone);
    },
  );

  it("falls back to neutral without a status", () => {
    expect(runStatusTone()).toBe("neutral");
    expect(runStatusTone(null)).toBe("neutral");
    expect(runStatusTone("something-new")).toBe("neutral");
  });
});
