import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { ErrorState } from "@/components/common/ErrorState";

describe("ErrorState", () => {
  it("renders the normalized error with its code and hint", () => {
    render(
      <ErrorState
        error={{
          code: "not_found",
          message: "Schedule not found.",
          hint: "Check the schedule id.",
        }}
      />,
    );

    expect(screen.getByRole("alert")).toBeInTheDocument();
    expect(screen.getByText("Couldn't load this section")).toBeInTheDocument();
    expect(screen.getByText("Schedule not found.")).toBeInTheDocument();
    expect(screen.getByText("Check the schedule id.")).toBeInTheDocument();
    expect(screen.getByText("not_found")).toBeInTheDocument();
  });

  it("omits the hint and the retry button when they are not provided", () => {
    render(<ErrorState error={{ code: "server_error", message: "Boom." }} />);

    expect(screen.queryByText(/Check the/)).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Retry" }),
    ).not.toBeInTheDocument();
  });

  it("calls onRetry when the retry button is clicked", async () => {
    const onRetry = vi.fn();
    const user = userEvent.setup();

    render(
      <ErrorState
        error={{ code: "network_error", message: "Can't reach the API." }}
        onRetry={onRetry}
      />,
    );

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(onRetry).toHaveBeenCalledTimes(1);
  });

  it("accepts a custom title", () => {
    render(
      <ErrorState
        error={{ code: "server_error", message: "Boom." }}
        title="Runs failed to load"
      />,
    );

    expect(screen.getByText("Runs failed to load")).toBeInTheDocument();
  });
});
