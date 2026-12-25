import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Route, Routes } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { RunDetail } from "@/features/runs";
import { ScheduleDetailPage } from "@/features/schedules/ScheduleDetailPage";
import { SubmissionDetailDialog } from "@/features/submissions/SubmissionDetailDialog";
import {
  jsonResponse,
  makeSubmission,
  renderWithProviders,
} from "@/features/submissions/test-utils";

const NOTICE = "The console can't read the task arguments";
const REASON =
  "cannot import 'shop.models.Color' for enum argument: No module named 'shop'";

/** Render the detail view of one record that the API returns as given. */
async function open(
  record: "run" | "schedule" | "submission",
  fields: Record<string, unknown>,
) {
  const bodies: Record<string, unknown> = {
    "/api/runs/inv_1": { id: "inv_1", task_name: "paint", status: "failed" },
    "/api/schedules/sch_1": {
      id: "sch_1",
      task_name: "paint",
      trigger: { kind: "interval", seconds: 300, fixed_rate: true },
      enabled: true,
      status: "active",
    },
    "/api/submissions/inv_1": makeSubmission({
      id: "inv_1",
      task_name: "paint",
      status: "failed",
    }),
  };
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const { pathname } = new URL(String(input), "http://localhost");
      const body = bodies[pathname];
      return jsonResponse(
        body
          ? { ...body, ...fields }
          : { data: [], meta: { limit: 100, offset: 0, total: 0 } },
      );
    }),
  );
  if (record === "submission") {
    renderWithProviders(
      <SubmissionDetailDialog
        submissionId="inv_1"
        onOpenChange={() => {}}
        onRequestCancel={() => {}}
      />,
    );
    await screen.findByText("Invocation");
    return;
  }
  renderWithProviders(
    <Routes>
      <Route path="/runs/:id" element={<RunDetail runId="inv_1" />} />
      <Route path="/schedules/new" element={<p>New schedule form</p>} />
      <Route path="/schedules/:id" element={<ScheduleDetailPage />} />
      <Route path="/submissions" element={<p>Submission form</p>} />
    </Routes>,
    { route: record === "run" ? "/runs/inv_1" : "/schedules/sch_1" },
  );
  await screen.findByRole("heading", { name: "paint" });
}

describe("ArgumentsNotice", () => {
  it.each(["run", "schedule", "submission"] as const)(
    "explains unreadable arguments on the %s detail",
    async (record) => {
      await open(record, { arguments_error: REASON });

      const notice = screen.getByRole("region", { name: NOTICE });
      expect(within(notice).getByRole("heading")).toHaveTextContent(NOTICE);
      expect(notice).toHaveTextContent(REASON);
      expect(notice).toHaveTextContent(
        /make the class importable where tasks run/i,
      );
    },
  );

  it.each([
    ["run", null],
    ["schedule", null],
    ["submission", null],
    ["run", undefined],
  ] as const)(
    "adds nothing to the %s detail when arguments_error is %s",
    async (record, value) => {
      await open(record, { arguments_error: value });

      expect(screen.queryByText(NOTICE)).not.toBeInTheDocument();
      expect(screen.queryByText(/importable/)).not.toBeInTheDocument();
    },
  );

  it.each([
    ["run", "submit the task again", "Submission form"],
    ["schedule", "create a new schedule", "New schedule form"],
  ] as const)(
    "links the %s notice to the replacement form by keyboard",
    async (record, name, destination) => {
      const user = userEvent.setup();
      await open(record, { arguments_error: REASON });

      const link = screen.getByRole("link", { name });
      for (let i = 0; i < 40 && document.activeElement !== link; i += 1) {
        await user.tab();
      }
      expect(link).toHaveFocus();
      await user.keyboard("{Enter}");
      expect(await screen.findByText(destination)).toBeInTheDocument();
    },
  );

  it.each([
    ["failed", true],
    ["timed_out", true],
    ["queued", false],
    ["succeeded", false],
  ])("offers the CLI retry for a %s run: %s", async (status, offered) => {
    await open("run", { arguments_error: REASON, status });

    const command = screen.queryByText("taskflow task retry inv_1");
    expect(command !== null).toBe(offered);
  });

  it("does not suggest a fix for a run that succeeded", async () => {
    await open("run", { arguments_error: REASON, status: "succeeded" });

    const notice = screen.getByRole("region", { name: NOTICE });
    expect(notice).toHaveTextContent("There is nothing to fix.");
    expect(within(notice).queryByRole("link")).not.toBeInTheDocument();
  });
});
