import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ApiTokenCard } from "@/components/auth/ApiTokenCard";
import { ToastProvider } from "@/components/ui";
import {
  clearApiToken,
  getApiToken,
  isApiTokenRemembered,
  saveApiToken,
} from "@/lib/api-token";

const KEY = "taskflow-api-token";

function renderCard() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <ToastProvider>
        <ApiTokenCard />
      </ToastProvider>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  clearApiToken();
  vi.stubGlobal(
    "fetch",
    vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            status: "ok",
            version: "0.3.0",
            scheduler_running: true,
            database: "sqlite",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
    ),
  );
});

describe("ApiTokenCard", () => {
  it("saves the token for this tab by default", async () => {
    const user = userEvent.setup();
    renderCard();

    await user.type(screen.getByLabelText("API token"), "secret");
    await user.click(screen.getByRole("button", { name: "Save token" }));

    expect(getApiToken()).toBe("secret");
    expect(sessionStorage.getItem(KEY)).toBe("secret");
    expect(localStorage.getItem(KEY)).toBeNull();
    expect(isApiTokenRemembered()).toBe(false);
  });

  it("remembers on this device when opted in", async () => {
    const user = userEvent.setup();
    renderCard();

    await user.type(screen.getByLabelText("API token"), "secret");
    await user.click(screen.getByLabelText(/Remember on this device/));
    await user.click(screen.getByRole("button", { name: "Save token" }));

    expect(localStorage.getItem(KEY)).toBe("secret");
    expect(sessionStorage.getItem(KEY)).toBeNull();
    expect(isApiTokenRemembered()).toBe(true);
  });

  it("clears a saved token", async () => {
    const user = userEvent.setup();
    saveApiToken("secret");
    renderCard();

    await user.click(screen.getByRole("button", { name: "Clear token" }));

    expect(getApiToken()).toBeNull();
    expect(sessionStorage.getItem(KEY)).toBeNull();
    expect(localStorage.getItem(KEY)).toBeNull();
  });

  it("reports a token the protected endpoints reject", async () => {
    // /api/health needs no token, so it says nothing about this one.
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: unknown) =>
        String(input).includes("/submissions")
          ? new Response(
              JSON.stringify({
                error: {
                  code: "invalid_token",
                  message: "the API token is invalid",
                },
              }),
              { status: 403 },
            )
          : new Response(JSON.stringify({ status: "ok", version: "0.3.0" })),
      ),
    );
    const user = userEvent.setup();
    renderCard();

    await user.type(screen.getByLabelText("API token"), "wrong");
    await user.click(screen.getByRole("button", { name: "Save token" }));

    expect(await screen.findByText("Not accepted")).toBeInTheDocument();
    expect(screen.getByText(/the API token is invalid/)).toBeInTheDocument();
    expect(screen.queryByText("Connected")).not.toBeInTheDocument();
  });
});
