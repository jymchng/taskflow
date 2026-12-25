import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { BrowserRouter } from "react-router-dom";
import { beforeAll, beforeEach, expect, it, vi } from "vitest";

import { App } from "@/App";
import { ToastProvider } from "@/components/ui";
import { jsonResponse } from "@/features/submissions/test-utils";
import { ThemeProvider } from "@/providers/theme";

const page = { data: [], meta: { limit: 100, offset: 0, total: 0 } };

// Load the lazy routes up front, so a slow first import cannot outlast findBy.
beforeAll(async () => {
  await import("@/pages/ScheduleNewPage");
  await import("@/pages/RunsPage");
  await import("@/pages/WorkflowsPage");
}, 30_000);

beforeEach(() => {
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) =>
      jsonResponse(
        String(input).includes("/tasks") ? [{ name: "reports.sync" }] : page,
      ),
    ),
  );
});

const heading = (name: string) =>
  screen.findByRole("heading", { level: 1, name });

/** Browser history: runs, new schedule (current, edited), workflows. */
async function editBetweenTwoPages() {
  window.history.replaceState(null, "", "/runs");
  render(
    <ThemeProvider>
      <QueryClientProvider client={new QueryClient()}>
        <ToastProvider>
          <BrowserRouter>
            <App />
          </BrowserRouter>
        </ToastProvider>
      </QueryClientProvider>
    </ThemeProvider>,
  );
  const user = userEvent.setup();
  const jump = async (name: string) => {
    await user.keyboard("{Control>}k{/Control}");
    await user.click(screen.getByRole("option", { name: new RegExp(`^${name}`) }));
    await heading(name);
  };
  await heading("Runs");
  await jump("New schedule");
  await jump("Workflows");
  act(() => window.history.back());
  await heading("New schedule");
  await user.type(await screen.findByLabelText("Description"), "draft text");
}

it.each([
  ["Back", -1, "Workflows", 1],
  ["Forward", 1, "Runs", -1],
])(
  "%s asks, keeps the edit when declined, and leaves history intact",
  async (_name, delta, otherSide, otherDelta) => {
    await editBetweenTwoPages();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);

    act(() => window.history.go(delta));
    await waitFor(() => expect(confirm).toHaveBeenCalledTimes(1));
    await waitFor(() => expect(window.location.pathname).toBe("/schedules/new"));
    expect(screen.getByLabelText("Description")).toHaveValue("draft text");

    // The entry on the other side still exists and is one step away.
    confirm.mockReturnValue(true);
    act(() => window.history.go(otherDelta));
    expect(await heading(otherSide)).toBeInTheDocument();
    expect(confirm).toHaveBeenCalledTimes(2);
  },
);

it("does not ask when nothing is unsaved", async () => {
  await editBetweenTwoPages();
  const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
  await userEvent.clear(screen.getByLabelText("Description"));

  act(() => window.history.back());

  expect(await heading("Runs")).toBeInTheDocument();
  expect(confirm).not.toHaveBeenCalled();
});
