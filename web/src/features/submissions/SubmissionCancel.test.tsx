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
import type { Submission } from "@/types/api";

const tasks = [{ name: "reports.nightly" }];

function row() {
  return screen.getByRole("row", { name: /reports\.nightly/ });
}

describe("cancelling a submission", () => {
  it("asks for confirmation before sending the request", async () => {
    const user = userEvent.setup();
    const fetchMock = stubApi({
      tasks,
      submissions: [makeSubmission()],
    });
    renderWithProviders(<SubmissionsPage />);

    await screen.findByRole("row", { name: /reports\.nightly/ });
    await user.click(
      within(row()).getByRole("button", { name: /cancel submission/i }),
    );

    const dialog = screen.getByRole("dialog");
    expect(
      within(dialog).getByText("Cancel this submission?"),
    ).toBeInTheDocument();
    expect(
      fetchMock.mock.calls.some(([, init]) => init?.method === "DELETE"),
    ).toBe(false);
  });

  it("shows the cancelled state optimistically, then confirms it", async () => {
    const user = userEvent.setup();
    let current: Submission[] = [makeSubmission()];
    let resolveCancel!: (response: Response) => void;
    const pending = new Promise<Response>((resolve) => {
      resolveCancel = resolve;
    });

    stubApi({
      tasks,
      onList: () => jsonResponse(current),
      onCancel: () => pending,
    });
    renderWithProviders(<SubmissionsPage />);

    await screen.findByRole("row", { name: /reports\.nightly/ });
    await user.click(
      within(row()).getByRole("button", { name: /cancel submission/i }),
    );
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", {
        name: "Cancel submission",
      }),
    );

    // Optimistic: the row flips before the API answers.
    expect(await within(row()).findByText("Cancelled")).toBeInTheDocument();

    current = [{ ...current[0], status: "cancelled" }];
    resolveCancel(jsonResponse(current[0]));

    expect(await screen.findByText("Submission cancelled")).toBeInTheDocument();
    await waitFor(() =>
      expect(within(row()).getByText("Cancelled")).toBeInTheDocument(),
    );
  });

  it("does not call a running task cancelled when it was only asked to stop", async () => {
    const user = userEvent.setup();
    const running = makeSubmission({ status: "running" });
    stubApi({
      tasks,
      submissions: [running],
      onCancel: () => jsonResponse(running),
    });
    renderWithProviders(<SubmissionsPage />);

    await screen.findByRole("row", { name: /reports\.nightly/ });
    await user.click(
      within(row()).getByRole("button", { name: /cancel submission/i }),
    );
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", {
        name: "Cancel submission",
      }),
    );

    expect(await screen.findByText("Asked to stop")).toBeInTheDocument();
    expect(screen.queryByText("Submission cancelled")).not.toBeInTheDocument();
    expect(within(row()).getByText("Running")).toBeInTheDocument();
  });

  it("rolls back and explains a 409", async () => {
    const user = userEvent.setup();
    stubApi({
      tasks,
      submissions: [makeSubmission({ status: "running" })],
      onCancel: () =>
        apiError(
          "not_cancellable",
          "The submission already finished.",
          409,
          "Check GET /api/submissions/{id}.",
        ),
    });
    renderWithProviders(<SubmissionsPage />);

    await screen.findByRole("row", { name: /reports\.nightly/ });
    await user.click(
      within(row()).getByRole("button", { name: /cancel submission/i }),
    );
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", {
        name: "Cancel submission",
      }),
    );

    expect(
      await screen.findByText("This submission can no longer be cancelled"),
    ).toBeInTheDocument();

    await waitFor(() =>
      expect(within(row()).getByText("Running")).toBeInTheDocument(),
    );
  });
});

describe("a submission cancelled before it started", () => {
  const cancelled = makeSubmission({ status: "cancelled" });

  it("never reads as unfinished", async () => {
    const user = userEvent.setup();
    stubApi({ tasks, submissions: [cancelled], onGet: () => jsonResponse(cancelled) });
    renderWithProviders(<SubmissionsPage />);

    await screen.findByRole("row", { name: /reports\.nightly/ });
    expect(within(row()).getByText("Never started")).toBeInTheDocument();
    expect(within(row()).queryByText("Not finished")).not.toBeInTheDocument();

    await user.click(within(row()).getByRole("button", { name: /^View/ }));
    const dialog = await screen.findByRole("dialog");
    expect(
      await within(dialog).findByText("Cancelled before it started, so there is no result."),
    ).toBeInTheDocument();
    expect(within(dialog).queryByText(/finished/i, { selector: "span, p" })).toBeNull();
  });
});
