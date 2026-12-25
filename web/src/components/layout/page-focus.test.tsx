import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeAll, beforeEach, expect, it, vi } from "vitest";

import { App } from "@/App";
import {
  jsonResponse,
  makeSubmission,
  renderWithProviders,
} from "@/features/submissions/test-utils";
import { ThemeProvider } from "@/providers/theme";
import type { Schedule, Submission } from "@/types/api";

/** The rule in web/docs/focus.md, checked through the whole console. */

const schedule: Schedule = {
  id: "sch_1",
  task_name: "reports.sync",
  trigger: { kind: "interval", seconds: 300, fixed_rate: true },
  enabled: true,
  status: "active",
  queue: "default",
  description: null,
};

let schedules: Schedule[];
let submissions: Submission[];

// Load the lazy routes up front, so a slow first import cannot outlast findBy.
beforeAll(async () => {
  await import("@/pages/SchedulesPage");
  await import("@/pages/ScheduleDetailPage");
  await import("@/pages/ScheduleNewPage");
  await import("@/pages/SubmissionsPage");
  await import("@/pages/WorkflowsPage");
}, 30_000);

beforeEach(() => {
  schedules = [schedule];
  submissions = [makeSubmission()];
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input), "http://localhost");
      const path = url.pathname.replace("/api", "");
      if (init?.method === "DELETE" && path === "/schedules/sch_1") {
        schedules = [];
        return new Response(null, { status: 204 });
      }
      if (path === "/schedules/sch_1") return jsonResponse(schedule);
      if (path === "/schedules" && init?.method === "POST") {
        return jsonResponse(schedule, 201);
      }
      if (path === "/tasks") return jsonResponse([{ name: "reports.sync" }]);
      if (path.startsWith("/submissions/")) {
        submissions = [makeSubmission({ status: "cancelled" })];
        return jsonResponse(submissions[0]);
      }
      if (path === "/submissions") {
        const status = url.searchParams.get("status");
        return jsonResponse(
          submissions.filter((item) => !status || item.status === status),
        );
      }
      const data = path === "/schedules" ? schedules : [];
      return jsonResponse({
        data,
        meta: { limit: 100, offset: 0, total: data.length },
      });
    }),
  );
});

function open(route: string) {
  renderWithProviders(
    <ThemeProvider>
      <App />
    </ThemeProvider>,
    { route },
  );
  return userEvent.setup();
}

const expectHeadingFocus = (name: string) =>
  waitFor(() =>
    expect(screen.getByRole("heading", { level: 1, name })).toHaveFocus(),
  );

it("leaves focus alone on the first load", async () => {
  open("/schedules");
  await screen.findByRole("heading", { level: 1, name: "Schedules" });
  expect(document.body).toHaveFocus();
});

it("focuses the new page's heading after a link and after the palette", async () => {
  const user = open("/workflows");
  await user.click(screen.getAllByRole("link", { name: "Schedules" })[0]);
  await expectHeadingFocus("Schedules");

  await user.click(screen.getByRole("button", { name: /Jump to/ }));
  // The palette takes focus one frame after it opens.
  await waitFor(() =>
    expect(screen.getByLabelText("Search destinations")).toHaveFocus(),
  );
  await user.keyboard("New schedule{Enter}");
  await expectHeadingFocus("New schedule");
});

it("focuses the created schedule's heading", async () => {
  const user = open("/schedules/new");
  await user.selectOptions(await screen.findByLabelText("Task"), "reports.sync");
  await user.click(screen.getByRole("button", { name: "Create schedule" }));
  await expectHeadingFocus("reports.sync");
});

it.each([
  ["from its page", "/schedules/sch_1"],
  ["from the list", "/schedules"],
])("focuses the list's heading after deleting a schedule %s", async (_n, route) => {
  const user = open(route);
  await user.click(await screen.findByRole("button", { name: "Delete schedule" }));
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: "Delete schedule",
    }),
  );
  await expectHeadingFocus("Schedules");
});

async function cancelFirst(route: string) {
  const user = open(route);
  await user.click(await screen.findByRole("button", { name: /^Cancel submission/ }));
  await user.click(
    within(screen.getByRole("dialog")).getByRole("button", {
      name: "Cancel submission",
    }),
  );
  await screen.findByText("Submission cancelled");
  return user;
}

it("keeps focus on the row's button after cancelling a submission", async () => {
  const user = await cancelFirst("/submissions");
  const button = screen.getByRole("button", { name: /^Cancel submission/ });
  await waitFor(() => expect(button).toHaveFocus());
  expect(button).toHaveAttribute("aria-disabled", "true");

  await user.click(button);
  expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
});

it("focuses the page heading when the cancelled row leaves the list", async () => {
  await cancelFirst("/submissions?status=queued");
  await expectHeadingFocus("Submissions");
});

it("skips to the content without adding a history entry", async () => {
  const user = open("/workflows");
  await screen.findByRole("heading", { level: 1, name: "Workflows" });
  const entries = window.history.length;
  await user.click(screen.getByRole("link", { name: "Skip to content" }));
  expect(screen.getByRole("main")).toHaveFocus();
  expect(window.location.hash).toBe("");
  expect(window.history.length).toBe(entries);
});
