import { act, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";

import { SchedulesListPage } from "@/features/schedules/SchedulesListPage";
import {
  apiError,
  jsonResponse,
  renderWithProviders,
} from "@/features/submissions/test-utils";
import type { Run, Schedule } from "@/types/api";

const schedule: Schedule = {
  id: "sch_1",
  task_name: "reports.sync",
  trigger: { kind: "interval", seconds: 300, fixed_rate: true },
  enabled: true,
  status: "active",
};

const run = (status: string): Run => ({
  id: "inv_1",
  schedule_id: "sch_1",
  task_name: "reports.sync",
  status,
});

/** Serve one schedule; `runs` is what GET /api/runs reports at the moment. */
function serve() {
  const server = {
    runs: [] as Run[],
    runNow: () => jsonResponse(run("queued"), 202),
    runReads: 0,
  };
  const page = (data: unknown[]) =>
    jsonResponse({ data, meta: { limit: 500, offset: 0, total: data.length } });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const { pathname } = new URL(String(input), "http://localhost");
      if (pathname === "/api/schedules/sch_1/run-now") return server.runNow();
      if (pathname === "/api/schedules") return page([schedule]);
      if (pathname === "/api/tasks") return jsonResponse([]);
      server.runReads += 1;
      return page(server.runs);
    }),
  );
  return server;
}

/** The table row, once its first run lookup has settled. */
async function openRow() {
  renderWithProviders(<SchedulesListPage />);
  const never = await screen.findByText("Never");
  return within(never.closest("tr") as HTMLElement);
}

afterEach(() => {
  vi.useRealTimers();
});

it("follows a dispatched run in Last run until it settles", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  const server = serve();
  const row = await openRow();
  const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });

  server.runs = [run("running")];
  await user.click(row.getByRole("button", { name: "Run now" }));
  expect(await row.findByText("Running")).toBeInTheDocument();
  expect(row.queryByText("Never")).not.toBeInTheDocument();

  server.runs = [run("succeeded")];
  await act(() => vi.advanceTimersByTimeAsync(5_000));
  expect(await row.findByText("Succeeded")).toBeInTheDocument();

  const settledReads = server.runReads;
  await act(() => vi.advanceTimersByTimeAsync(20_000));
  expect(server.runReads).toBe(settledReads);
});

it("shows only runs the API reports, not the dispatched one", async () => {
  const server = serve();
  const row = await openRow();
  const before = server.runReads;
  await userEvent.click(row.getByRole("button", { name: "Run now" }));
  await screen.findByText("Run dispatched");
  await vi.waitFor(() => expect(server.runReads).toBeGreaterThan(before));
  expect(row.getByText("Never")).toBeInTheDocument();
  expect(row.queryByText("Queued")).not.toBeInTheDocument();
});

it("leaves Last run alone when the dispatch fails", async () => {
  const server = serve();
  server.runNow = () => apiError("task_not_registered", "Not registered", 409);
  const row = await openRow();
  await userEvent.click(row.getByRole("button", { name: "Run now" }));
  expect(await screen.findByText("Couldn't start a run")).toBeInTheDocument();
  expect(row.getByText("Never")).toBeInTheDocument();
});
