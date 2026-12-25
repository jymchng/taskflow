import { screen } from "@testing-library/react";
import userEvent, { type UserEvent } from "@testing-library/user-event";
import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

import { App } from "@/App";
import {
  apiError,
  jsonResponse,
  renderWithProviders,
} from "@/features/submissions/test-utils";
import { ThemeProvider } from "@/providers/theme";
import type { Schedule } from "@/types/api";

const schedule: Schedule = {
  id: "sch_1",
  task_name: "reports.sync",
  trigger: { kind: "interval", seconds: 300, fixed_rate: true },
  enabled: true,
  status: "active",
  queue: "default",
  description: null,
};

const LEAVE_PROMPT =
  "You have unsaved changes. Leave this page and discard them?";

/** Serve one schedule; `getSchedule` can be swapped to fail later reads. */
function serve() {
  const server = { getSchedule: () => jsonResponse(schedule) };
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const { pathname } = new URL(String(input), "http://localhost");
      if (pathname === "/api/schedules/sch_1") return server.getSchedule();
      if (pathname === "/api/schedules/sch_1/run-now") {
        return jsonResponse(
          { id: "inv_1", task_name: "reports.sync", status: "succeeded" },
          202,
        );
      }
      if (pathname === "/api/tasks") {
        return jsonResponse([{ name: "reports.sync" }]);
      }
      return jsonResponse({
        data: [],
        meta: { limit: 100, offset: 0, total: 0 },
      });
    }),
  );
  return server;
}

const open = (route: string) =>
  renderWithProviders(
    <ThemeProvider>
      <App />
    </ThemeProvider>,
    { route },
  );

async function startEdit(user: UserEvent) {
  await user.click(await screen.findByRole("button", { name: "Edit" }));
  const field = screen.getByLabelText("Description");
  await user.type(field, "draft text");
  return field;
}

async function jumpTo(user: UserEvent, destination: string) {
  await user.keyboard("{Control>}k{/Control}");
  await user.type(
    screen.getByRole("combobox", { name: "Search destinations" }),
    `${destination}{Enter}`,
  );
}

// Load the lazy routes up front, so a slow first import cannot outlast findBy.
beforeAll(async () => {
  await import("@/pages/ScheduleDetailPage");
  await import("@/pages/ScheduleNewPage");
  await import("@/pages/RunsPage");
}, 30_000);

beforeEach(() => {
  vi.stubGlobal("scrollTo", () => {});
});

describe("leaving through the command palette", () => {
  it("asks first and keeps the edit when declined", async () => {
    serve();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    open("/schedules/sch_1");
    const user = userEvent.setup();
    const field = await startEdit(user);

    await jumpTo(user, "Executions and their");
    expect(confirm).toHaveBeenCalledExactlyOnceWith(LEAVE_PROMPT);
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(field).toHaveValue("draft text");
    expect(field).toHaveFocus();
  });

  it("asks first when a destination is clicked, and leaves when accepted", async () => {
    serve();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(true);
    open("/schedules/sch_1");
    const user = userEvent.setup();
    await startEdit(user);

    await user.keyboard("{Control>}k{/Control}");
    await user.click(screen.getByRole("option", { name: /^Runs/ }));
    expect(confirm).toHaveBeenCalledExactlyOnceWith(LEAVE_PROMPT);
    expect(
      await screen.findByRole("heading", { level: 1, name: "Runs" }),
    ).toBeInTheDocument();
  });

  it("matches the prompt links show", async () => {
    serve();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    open("/schedules/sch_1");
    const user = userEvent.setup();
    await startEdit(user);
    await user.click(screen.getAllByRole("link", { name: "Runs" })[0]);
    expect(confirm).toHaveBeenCalledExactlyOnceWith(LEAVE_PROMPT);
  });

  it("does not ask without changes, or for the page already open", async () => {
    serve();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    open("/schedules/new");
    const user = userEvent.setup();
    const field = await screen.findByLabelText("Description");
    await user.type(field, "draft text");
    await jumpTo(user, "New schedule");
    expect(confirm).not.toHaveBeenCalled();
    expect(field).toHaveValue("draft text");

    await user.clear(field);
    await jumpTo(user, "Executions and their");
    expect(
      await screen.findByRole("heading", { level: 1, name: "Runs" }),
    ).toBeInTheDocument();
    expect(confirm).not.toHaveBeenCalled();
  });
});

describe("a failed background refetch", () => {
  it("keeps the page and the open edit, and recovers on retry", async () => {
    const server = serve();
    open("/schedules/sch_1");
    const user = userEvent.setup();
    const field = await startEdit(user);

    server.getSchedule = () =>
      apiError("backend_unavailable", "The API is unavailable.", 503);
    await user.click(screen.getByRole("button", { name: "Run now" }));

    expect(
      await screen.findByText("Couldn't refresh the schedule"),
    ).toBeInTheDocument();
    expect(screen.getByText("The API is unavailable.")).toBeInTheDocument();
    expect(field).toBeInTheDocument();
    expect(field).toHaveValue("draft text");

    server.getSchedule = () => jsonResponse(schedule);
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await vi.waitFor(() =>
      expect(
        screen.queryByText("Couldn't refresh the schedule"),
      ).not.toBeInTheDocument(),
    );
    expect(field).toBeInTheDocument();
    expect(field).toHaveValue("draft text");
  });

  it("keeps the open edit when the schedule was deleted elsewhere", async () => {
    const server = serve();
    open("/schedules/sch_1");
    const user = userEvent.setup();
    const field = await startEdit(user);

    server.getSchedule = () =>
      apiError("schedule_not_found", "schedule 'sch_1' does not exist", 404);
    await user.click(screen.getByRole("button", { name: "Run now" }));
    expect(
      await screen.findByText("schedule 'sch_1' does not exist"),
    ).toBeInTheDocument();
    expect(field).toBeInTheDocument();
    expect(field).toHaveValue("draft text");
  });

  it("still replaces the page when the first load fails", async () => {
    const server = serve();
    server.getSchedule = () =>
      apiError("schedule_not_found", "schedule 'sch_1' does not exist", 404);
    open("/schedules/sch_1");
    expect(await screen.findByText("Schedule not found")).toBeInTheDocument();
  });
});
