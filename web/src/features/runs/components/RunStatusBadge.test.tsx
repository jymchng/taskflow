import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { RunStatusBadge } from "@/features/runs/components/RunStatusBadge";

/** Every run status with the label and tone class the badge must render. */
const CASES = [
  ["pending", "Pending", "text-warning"],
  ["scheduled", "Scheduled", "text-muted"],
  ["queued", "Queued", "text-warning"],
  ["claimed", "Claimed", "text-info"],
  ["running", "Running", "text-info"],
  ["retrying", "Retrying", "text-warning"],
  ["succeeded", "Succeeded", "text-success"],
  ["failed", "Failed", "text-danger"],
  ["timed_out", "Timed Out", "text-danger"],
  ["cancelled", "Cancelled", "text-muted"],
] as const;

describe("RunStatusBadge", () => {
  it.each(CASES)("renders %s as %s", (status, label, toneClass) => {
    const { container } = render(<RunStatusBadge status={status} />);

    const badge = screen.getByText(label);
    expect(badge).toHaveClass(toneClass);
    // The dot is decorative; the status is already in the text.
    expect(container.querySelector('span[aria-hidden="true"]')).not.toBeNull();
  });

  it("renders an unknown status from a newer backend verbatim", () => {
    render(<RunStatusBadge status="pending_cancel" />);

    expect(screen.getByText("Pending Cancel")).toHaveClass("text-muted");
  });

  it("renders Unknown for a missing status", () => {
    render(<RunStatusBadge status={null} />);

    expect(screen.getByText("Unknown")).toHaveClass("text-muted");
  });
});
