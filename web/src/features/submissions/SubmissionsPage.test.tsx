import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";

import { SubmissionsPage } from "@/features/submissions/SubmissionsPage";
import {
  apiError,
  jsonResponse,
  makeSubmission,
  renderWithProviders,
  stubApi,
} from "@/features/submissions/test-utils";

const tasks = [{ name: "reports.nightly" }, { name: "ping" }];

describe("SubmissionsPage list", () => {
  it("shows the empty state when there are no submissions", async () => {
    stubApi({ tasks, submissions: [] });
    renderWithProviders(<SubmissionsPage />);

    expect(await screen.findByText("No submissions yet")).toBeInTheDocument();
    expect(
      screen.getByText(/Submit a task above/),
    ).toBeInTheDocument();
  });

  it("renders rows with task, status and timing", async () => {
    stubApi({
      tasks,
      submissions: [
        makeSubmission({
          id: "inv_1",
          task_name: "reports.nightly",
          status: "queued",
        }),
        makeSubmission({
          id: "inv_2",
          task_name: "ping",
          status: "succeeded",
          finished_at: "2026-12-22T10:00:05Z",
          result: "pong",
        }),
      ],
    });
    renderWithProviders(<SubmissionsPage />);

    const first = await screen.findByRole("row", {
      name: /reports\.nightly/,
    });
    expect(within(first).getByText("Queued")).toBeInTheDocument();

    const second = screen.getByRole("row", { name: /ping/ });
    expect(within(second).getByText("Succeeded")).toBeInTheDocument();
  });

  it("shows the error state with a retry when the list fails", async () => {
    stubApi({
      tasks,
      onList: () => apiError("server_error", "The list blew up.", 500),
    });
    renderWithProviders(<SubmissionsPage />);

    expect(await screen.findByText("The list blew up.")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
  });

  it("pages with offset and resets the page when the size changes", async () => {
    const user = userEvent.setup();
    const seen: string[] = [];
    stubApi({
      tasks,
      onList: (url) => {
        seen.push(url.search);
        const limit = Number(url.searchParams.get("limit") ?? 50);
        const offset = Number(url.searchParams.get("offset") ?? 0);
        return jsonResponse(
          Array.from({ length: limit }, (_, index) =>
            makeSubmission({ id: `inv_${offset + index}` }),
          ),
        );
      },
    });
    renderWithProviders(<SubmissionsPage />, {
      route: "/submissions?limit=25",
    });

    const next = await screen.findByRole("button", { name: "Next" });
    expect(screen.getByRole("button", { name: "Previous" })).toBeDisabled();

    await user.click(next);
    await waitFor(() =>
      expect(seen.some((search) => search.includes("offset=25"))).toBe(true),
    );
    expect(screen.getByRole("button", { name: "Previous" })).toBeEnabled();

    await user.selectOptions(screen.getByLabelText("Page size"), "100");
    await waitFor(() => {
      const last = seen.at(-1) ?? "";
      // A new page size starts from the first page; offset 0 is still sent.
      expect(last).toContain("limit=100");
      expect(last).toContain("offset=0");
    });
  });

  it("forwards the status filter to the API", async () => {
    const user = userEvent.setup();
    const seen: string[] = [];
    stubApi({
      tasks,
      onList: (url) => {
        seen.push(url.search);
        return jsonResponse([]);
      },
    });
    renderWithProviders(<SubmissionsPage />);

    await screen.findByText("No submissions yet");
    await user.selectOptions(screen.getByLabelText("Status"), "failed");

    await waitFor(() =>
      expect(seen.some((search) => search.includes("status=failed"))).toBe(true),
    );
  });
});

