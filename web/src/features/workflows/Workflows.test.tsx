import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

import { App } from "@/App";
import {
  apiError,
  jsonResponse,
  renderWithProviders,
} from "@/features/submissions/test-utils";
import { ThemeProvider } from "@/providers/theme";
import type { WorkflowGraph, WorkflowInfo } from "@/types/api";

const MARKUP = '<img src=x onerror="alert(1)">';

const graph: WorkflowGraph = {
  workflow_id: "wf_1",
  name: "order-flow",
  version: 2,
  status: "failed",
  nodes: [
    { name: "order", task: "create_order", status: "succeeded", depends_on: [] },
    {
      name: "charge",
      task: "charge_payment",
      status: "failed",
      depends_on: ["order"],
      error: `RuntimeError: ${MARKUP}`,
      compensation: "refund",
      compensation_status: "compensated",
    },
    {
      name: MARKUP,
      task: "notify",
      status: "skipped",
      depends_on: ["order", "charge"],
      wait_for_event: "approved",
      fanout: [
        { name: "notify#0", status: "succeeded" },
        { name: "notify#1", status: "failed" },
      ],
    },
  ],
  edges: [
    { from: "order", to: "charge" },
    { from: "order", to: MARKUP },
    { from: "charge", to: MARKUP },
  ],
};

function workflow(index: number, status = "completed"): WorkflowInfo {
  return {
    id: `wf_${index}`,
    name: `flow-${index}`,
    version: 1,
    status,
    step_count: 3,
    steps_by_status: { succeeded: 2, failed: 1 },
  };
}

/** Serve the workflow endpoints; returns the requested paths. */
function serve(respond: (url: URL) => Response) {
  const requests: string[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), "http://localhost");
      requests.push(url.pathname + url.search);
      return respond(url);
    }),
  );
  return requests;
}

function servePages(all: WorkflowInfo[]) {
  return serve((url) => {
    const limit = Number(url.searchParams.get("limit"));
    const offset = Number(url.searchParams.get("offset"));
    const status = url.searchParams.get("status");
    const matching = all.filter((item) => !status || item.status === status);
    return jsonResponse({
      data: matching.slice(offset, offset + limit),
      meta: { limit, offset, total: matching.length },
    });
  });
}

const open = (route: string) =>
  renderWithProviders(
    <ThemeProvider>
      <App />
    </ThemeProvider>,
    { route },
  );

// Load the lazy routes up front, so a slow first import cannot outlast findBy.
beforeAll(async () => {
  await import("@/pages/WorkflowsPage");
  await import("@/pages/WorkflowDetailPage");
}, 30_000);

beforeEach(() => {
  vi.stubGlobal("scrollTo", () => {});
});

afterEach(() => {
  vi.useRealTimers();
});

describe("/workflows", () => {
  it("lists executions with a link to each graph", async () => {
    servePages([workflow(1, "failed")]);
    open("/workflows");
    const link = await screen.findByRole("link", { name: /flow-1/ });
    expect(link).toHaveAttribute("href", "/workflows/wf_1");
    const row = link.closest("tr") as HTMLElement;
    expect(within(row).getByText("Failed")).toBeInTheDocument();
    expect(within(row).getByText("2 succeeded, 1 failed")).toBeInTheDocument();
  });

  it("pages by offset, keeps focus, and filters from the first page", async () => {
    const requests = servePages(
      Array.from({ length: 60 }, (_, index) =>
        workflow(index, index % 2 ? "failed" : "completed"),
      ),
    );
    open("/workflows");
    const user = userEvent.setup();
    expect(await screen.findByText("1–25 of 60")).toBeInTheDocument();

    const next = screen.getByRole("button", { name: "Next" });
    await user.click(next);
    expect(await screen.findByText("26–50 of 60")).toBeInTheDocument();
    expect(next).toHaveFocus();
    await user.click(next);
    expect(await screen.findByText("51–60 of 60")).toBeInTheDocument();
    expect(next).toBeDisabled();

    await user.selectOptions(screen.getByLabelText("Status"), "failed");
    expect(await screen.findByText("1–25 of 30")).toBeInTheDocument();
    expect(requests[requests.length - 1]).toBe(
      "/api/workflows?status=failed&limit=25&offset=0",
    );
  });

  it("ignores URL values the API would reject", async () => {
    const requests = servePages([workflow(1)]);
    open("/workflows?status=bogus&offset=-3");
    await screen.findByRole("link", { name: /flow-1/ });
    expect(requests).toEqual(["/api/workflows?limit=25&offset=0"]);
  });

  it("explains an empty list, an empty filter and an empty page", async () => {
    servePages([]);
    const first = open("/workflows");
    expect(await screen.findByText("No workflows yet")).toBeInTheDocument();
    first.unmount();

    const second = open("/workflows?status=failed");
    expect(
      await screen.findByText("No workflows match this status"),
    ).toBeInTheDocument();
    second.unmount();

    servePages([workflow(1)]);
    open("/workflows?offset=50");
    await userEvent.click(
      await screen.findByRole("button", { name: "First page" }),
    );
    expect(await screen.findByText("1–1 of 1")).toBeInTheDocument();
  });

  it("shows the API error and retries", async () => {
    let healthy = false;
    serve(() =>
      healthy
        ? jsonResponse({
            data: [workflow(1)],
            meta: { limit: 25, offset: 0, total: 1 },
          })
        : apiError("internal_error", "Internal server error", 500),
    );
    open("/workflows");
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Internal server error",
    );
    healthy = true;
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("link", { name: /flow-1/ })).toBeVisible();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});

describe("/workflows/:id", () => {
  it("draws every step with its status in words", async () => {
    const requests = serve(() => jsonResponse(graph));
    const { container } = open("/workflows/wf_1");
    const view = await screen.findByRole("group", { name: "Workflow graph" });
    expect(requests).toEqual(["/api/workflows/wf_1/graph"]);
    expect(
      within(view)
        .getAllByRole("button")
        .map((button) => button.textContent),
    ).toEqual(["orderSucceeded", "chargeFailed", `${MARKUP}Skipped`]);
    expect(view.querySelectorAll("path[marker-end]")).toHaveLength(3);
    expect(screen.getByRole("heading", { level: 1 })).toHaveTextContent(
      "order-flow",
    );
    // Names and errors come from users: they must stay text.
    expect(container.querySelector("img")).toBeNull();
  });

  it("lists the same steps, dependencies and errors as text", async () => {
    serve(() => jsonResponse(graph));
    open("/workflows/wf_1");
    const charge = await screen.findByRole("listitem", {
      name: "charge: Failed",
    });
    expect(charge).toHaveTextContent("Depends onorder");
    expect(charge).toHaveTextContent("refund · Compensated");
    expect(
      within(charge).getByRole("region", { name: "Error from charge" }),
    ).toHaveTextContent(`RuntimeError: ${MARKUP}`);

    const last = screen.getByRole("listitem", { name: `${MARKUP}: Skipped` });
    expect(last).toHaveTextContent("Depends onorder, charge");
    expect(last).toHaveTextContent("Waits for eventapproved");
    expect(last).toHaveTextContent("Fan-out: 1 of 2 succeeded");
  });

  it("moves focus from a graph step to its entry with the keyboard", async () => {
    serve(() => jsonResponse(graph));
    open("/workflows/wf_1");
    const user = userEvent.setup();
    const step = await screen.findByRole("button", { name: "charge: Failed" });
    act(() => step.focus());
    await user.keyboard("{Enter}");
    expect(screen.getByRole("listitem", { name: "charge: Failed" })).toHaveFocus();
  });

  it("says when the workflow does not exist", async () => {
    serve(() =>
      apiError("workflow_not_found", "workflow 'wf_x' does not exist", 404),
    );
    open("/workflows/wf_x");
    expect(await screen.findByText("Workflow not found")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("handles an execution without steps", async () => {
    serve(() => jsonResponse({ ...graph, nodes: [], edges: [] }));
    open("/workflows/wf_1");
    expect(await screen.findByText("No steps recorded")).toBeInTheDocument();
  });

  it("polls while active, keeps the graph through a failed poll, then stops", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const responses = [
      jsonResponse({ ...graph, status: "running" }),
      apiError("internal_error", "Internal server error", 500),
      jsonResponse(graph),
    ];
    const requests = serve(() => responses.shift() ?? jsonResponse(graph));
    open("/workflows/wf_1");
    await screen.findByRole("group", { name: "Workflow graph" });

    await act(() => vi.advanceTimersByTimeAsync(5_000));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Couldn't refresh this workflow",
    );
    expect(screen.getByRole("group", { name: "Workflow graph" })).toBeVisible();

    await act(() => vi.advanceTimersByTimeAsync(5_000));
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
    await act(() => vi.advanceTimersByTimeAsync(20_000));
    expect(requests).toHaveLength(3);
  });

  it("does not poll in a hidden tab", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
    const requests = serve(() => jsonResponse({ ...graph, status: "running" }));
    open("/workflows/wf_1");
    await screen.findByRole("group", { name: "Workflow graph" });
    await act(() => vi.advanceTimersByTimeAsync(20_000));
    expect(requests).toHaveLength(1);
  });
});
