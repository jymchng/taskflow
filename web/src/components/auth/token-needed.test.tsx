import { act, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

import { App } from "@/App";
import {
  apiError,
  jsonResponse,
  renderWithProviders,
} from "@/features/submissions/test-utils";
import { markAuthRequired } from "@/lib/api-token";
import { ThemeProvider } from "@/providers/theme";

const NEEDED = "Refused: an API token is needed. Add it in Settings.";

const schedule = {
  id: "sch_1",
  task_name: "reports.sync",
  trigger: { kind: "interval", seconds: 300, fixed_rate: true },
  enabled: true,
  status: "active",
  queue: "default",
  description: null,
};

/** An API with a token configured: reads work, changes and submissions do not. */
function serve() {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const { pathname } = new URL(String(input), "http://localhost");
      if (init?.method || pathname.startsWith("/api/submissions")) {
        return apiError(
          "authentication_required",
          "this endpoint requires an API token",
          401,
        );
      }
      if (pathname === "/api/schedules/sch_1") return jsonResponse(schedule);
      if (pathname === "/api/tasks") {
        return jsonResponse([{ name: "reports.sync", queue: "default" }]);
      }
      return jsonResponse({
        data: [],
        meta: { limit: 100, offset: 0, total: 0 },
      });
    }),
  );
}

const open = (route: string) =>
  renderWithProviders(
    <ThemeProvider>
      <App />
    </ThemeProvider>,
    { route },
  );

beforeAll(async () => {
  await import("@/pages/ScheduleDetailPage");
  await import("@/pages/ScheduleNewPage");
  await import("@/pages/SchedulesPage");
  await import("@/pages/SubmissionsPage");
  await import("@/pages/SettingsPage");
}, 30_000);

beforeEach(() => {
  vi.stubGlobal("scrollTo", () => {});
  serve();
});

afterEach(() => act(() => markAuthRequired(false)));

/** Follow the link in the refusal, then come back through the sidebar. */
async function visitSettings(
  user: ReturnType<typeof userEvent.setup>,
  refusal: string,
) {
  const alert = (await screen.findAllByText(refusal))
    .map((title) => title.closest<HTMLElement>("form [role=alert]"))
    .find(Boolean);
  expect(alert).toHaveTextContent(NEEDED);
  await user.click(
    within(alert!).getByRole("link", { name: "Open Settings" }),
  );
  await screen.findByRole("heading", { level: 1, name: "Settings" });
}

describe("an action refused for want of a token", () => {
  it("keeps a new schedule while the user visits Settings", async () => {
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    open("/schedules/new");
    const user = userEvent.setup();
    await screen.findByRole("option", { name: /reports\.sync/ });
    await user.selectOptions(screen.getByLabelText("Task"), "reports.sync");
    await user.type(screen.getByLabelText("Description"), "nightly");
    await user.click(screen.getByRole("button", { name: "Create schedule" }));

    await visitSettings(user, "Couldn't create the schedule");
    expect(confirm).not.toHaveBeenCalled();

    await user.click(screen.getAllByRole("link", { name: "Schedules" })[0]);
    await user.click(
      (await screen.findAllByRole("link", { name: /New schedule/ }))[0],
    );
    expect(await screen.findByLabelText("Description")).toHaveValue("nightly");
    expect(await screen.findByLabelText("Task")).toHaveValue("reports.sync");
  }, 20_000);

  it("keeps a submission while the user visits Settings", async () => {
    open("/submissions");
    const user = userEvent.setup();
    // The list's filter has a task field too.
    const form = async () =>
      within((await screen.findByLabelText("Queue")).closest("form")!);
    const task = { name: /reports\.sync/ };
    await (await form()).findByRole("option", task);
    await user.selectOptions((await form()).getByLabelText("Task"), "reports.sync");
    await user.type((await form()).getByLabelText("Queue"), "slow");
    await user.click((await form()).getByRole("button", { name: "Submit" }));

    await visitSettings(user, "Couldn't submit the task");
    await user.click(screen.getAllByRole("link", { name: "Submissions" })[0]);
    expect((await form()).getByLabelText("Queue")).toHaveValue("slow");
    await (await form()).findByRole("option", task);
    expect((await form()).getByLabelText("Task")).toHaveValue("reports.sync");
  }, 20_000);

  it("keeps an edit, and says what is needed for run-now", async () => {
    open("/schedules/sch_1");
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: "Run now" }));
    expect(await screen.findByText(NEEDED)).toBeInTheDocument();
    // The banner outlasts the reads that follow the refusal.
    expect(
      screen.getByText("The API needs an access token"),
    ).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Edit" }));
    await user.type(screen.getByLabelText("Description"), "draft text");
    await user.click(screen.getByRole("button", { name: /Save/ }));
    await screen.findByText("Couldn't update the schedule");
    expect(screen.getByLabelText("Description")).toHaveValue("draft text");
  }, 20_000);
});
