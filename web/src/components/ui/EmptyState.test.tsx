import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { EmptyState } from "@/components/ui";

describe("EmptyState", () => {
  it("renders the title, description, icon and action", () => {
    render(
      <EmptyState
        icon={<span data-testid="empty-icon" />}
        title="No runs yet"
        description="Runs appear here when a schedule fires."
        action={<button type="button">Browse schedules</button>}
      />,
    );

    expect(screen.getByText("No runs yet")).toBeInTheDocument();
    expect(
      screen.getByText("Runs appear here when a schedule fires."),
    ).toBeInTheDocument();
    expect(screen.getByTestId("empty-icon")).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Browse schedules" }),
    ).toBeInTheDocument();
  });

  it("renders only the title for the minimal empty state", () => {
    render(<EmptyState title="Nothing here" />);

    expect(screen.getByText("Nothing here")).toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
});
