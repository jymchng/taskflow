import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";

import { SubmissionForm } from "@/features/submissions/SubmissionForm";
import {
  jsonResponse,
  renderWithProviders,
  stubApi,
} from "@/features/submissions/test-utils";

const tasks = [
  { name: "reports.nightly", queue: "reports", description: "Build the report" },
  { name: "ping" },
];

describe("SubmissionForm", () => {
  it("requires a task and does not submit", async () => {
    const user = userEvent.setup();
    const fetchMock = stubApi({ tasks });
    renderWithProviders(<SubmissionForm />);

    await screen.findByRole("option", { name: "reports.nightly" });
    await user.click(screen.getByRole("button", { name: /submit/i }));

    expect(await screen.findByText("Choose a task.")).toBeInTheDocument();
    expect(
      fetchMock.mock.calls.some(([, init]) => init?.method === "POST"),
    ).toBe(false);
  });

  it("rejects invalid JSON args and kwargs inline", async () => {
    const user = userEvent.setup();
    stubApi({ tasks });
    renderWithProviders(<SubmissionForm />);

    await screen.findByRole("option", { name: "reports.nightly" });
    await user.selectOptions(screen.getByLabelText("Task"), "reports.nightly");

    const args = screen.getByLabelText("Args");
    await user.clear(args);
    await user.type(args, "not-json");
    const kwargs = screen.getByLabelText("Kwargs");
    await user.clear(kwargs);
    await user.click(kwargs);
    await user.paste("[1, 2]");

    await user.click(screen.getByRole("button", { name: /submit/i }));

    expect(await screen.findByText(/Invalid JSON/)).toBeInTheDocument();
    expect(
      screen.getByText(/Expected a JSON object/),
    ).toBeInTheDocument();
  });

  it("rejects a fractional priority and a negative delay", async () => {
    const user = userEvent.setup();
    stubApi({ tasks });
    renderWithProviders(<SubmissionForm />);

    await screen.findByRole("option", { name: "ping" });
    await user.selectOptions(screen.getByLabelText("Task"), "ping");
    await user.type(screen.getByLabelText("Priority"), "1.5");
    await user.type(screen.getByLabelText("Delay (seconds)"), "-1");

    await user.click(screen.getByRole("button", { name: /submit/i }));

    expect(
      await screen.findByText("Priority must be a whole number."),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Delay must be zero or more seconds."),
    ).toBeInTheDocument();
  });

  it("submits the payload and shows the created submission", async () => {
    const user = userEvent.setup();
    const created = {
      id: "inv_created",
      invocation_id: "inv_created",
      task_name: "reports.nightly",
      status: "queued",
      queue: "reports",
      priority: 5,
      submitted_at: "2026-12-22T10:00:00Z",
      scheduled_at: "2026-12-22T10:00:00Z",
      started_at: null,
      finished_at: null,
      attempts: 0,
      result: null,
      error: null,
    };
    const fetchMock = stubApi({
      tasks,
      onCreate: () => jsonResponse(created, 201),
    });
    renderWithProviders(<SubmissionForm />);

    await screen.findByRole("option", { name: "reports.nightly" });
    await user.selectOptions(screen.getByLabelText("Task"), "reports.nightly");

    const args = screen.getByLabelText("Args");
    await user.clear(args);
    await user.click(args);
    await user.paste('["2026-12-22"]');
    const kwargs = screen.getByLabelText("Kwargs");
    await user.clear(kwargs);
    await user.click(kwargs);
    await user.paste('{"format": "pdf"}');

    await user.type(screen.getByLabelText("Priority"), "5");
    await user.type(screen.getByLabelText("Idempotency key"), "nightly-1");

    await user.click(screen.getByRole("button", { name: /submit/i }));

    await waitFor(() => {
      expect(
        fetchMock.mock.calls.some(([, init]) => init?.method === "POST"),
      ).toBe(true);
    });

    const [, init] = fetchMock.mock.calls.find(
      ([, options]) => options?.method === "POST",
    ) as [string, RequestInit];
    expect(JSON.parse(String(init.body))).toEqual({
      task_name: "reports.nightly",
      args: ["2026-12-22"],
      kwargs: { format: "pdf" },
      priority: 5,
      idempotency_key: "nightly-1",
    });

    expect(await screen.findByText("inv_created")).toBeInTheDocument();
    expect(await screen.findByText("Task submitted")).toBeInTheDocument();
    // The idempotency key is cleared after a submission.
    expect(screen.getByLabelText("Idempotency key")).toHaveValue("");
  });
});
