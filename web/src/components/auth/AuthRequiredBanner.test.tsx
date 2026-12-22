import { act, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it } from "vitest";

import { AuthRequiredBanner } from "@/components/auth/AuthRequiredBanner";
import { markAuthRequired } from "@/lib/api-token";

afterEach(() => {
  act(() => markAuthRequired(false));
});

describe("AuthRequiredBanner", () => {
  it("stays hidden until the API asks for credentials", () => {
    const { rerender } = render(
      <MemoryRouter>
        <AuthRequiredBanner />
      </MemoryRouter>,
    );
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();

    act(() => markAuthRequired(true));
    rerender(
      <MemoryRouter>
        <AuthRequiredBanner />
      </MemoryRouter>,
    );

    expect(screen.getByRole("alert")).toHaveTextContent(
      "The API needs an access token",
    );
    expect(screen.getByRole("link", { name: "Open Settings" })).toHaveAttribute(
      "href",
      "/settings",
    );
  });
});
