import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import type { ReactElement } from "react";
import { MemoryRouter } from "react-router-dom";
import { vi } from "vitest";

import { ToastProvider } from "@/components/ui";
import type { RegisteredTask, Submission } from "@/types/api";

/**
 * Test-only helpers for the submissions slice: a provider wrapper and a fetch
 * stub that answers the submission API by method and path.
 */

export function renderWithProviders(
  ui: ReactElement,
  { route = "/submissions" }: { route?: string } = {},
) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });

  return render(
    <QueryClientProvider client={queryClient}>
      <ToastProvider>
        <MemoryRouter initialEntries={[route]}>{ui}</MemoryRouter>
      </ToastProvider>
    </QueryClientProvider>,
  );
}

export function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

export function apiError(
  code: string,
  message: string,
  status: number,
  hint?: string,
): Response {
  return jsonResponse(
    { error: hint ? { code, message, hint } : { code, message } },
    status,
  );
}

export function makeSubmission(
  overrides: Partial<Submission> = {},
): Submission {
  return {
    id: "inv_0001",
    invocation_id: "inv_0001",
    task_name: "reports.nightly",
    status: "queued",
    queue: "default",
    priority: 0,
    submitted_at: "2026-12-22T10:00:00Z",
    scheduled_at: "2026-12-22T10:00:00Z",
    started_at: null,
    finished_at: null,
    attempts: 0,
    result: null,
    error: null,
    ...overrides,
  };
}

export interface ApiHandlers {
  tasks?: RegisteredTask[];
  submissions?: Submission[];
  onList?: (url: URL) => Response | Promise<Response>;
  onCreate?: (body: Record<string, unknown>) => Response | Promise<Response>;
  onGet?: (id: string) => Response | Promise<Response>;
  onCancel?: (id: string) => Response | Promise<Response>;
}

/** Install a fetch stub that routes the submission API to the handlers. */
export function stubApi(handlers: ApiHandlers = {}) {
  const fetchMock = vi.fn(
    async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      const raw = String(input);
      const url = new URL(raw, "http://localhost");
      const method = (init?.method ?? "GET").toUpperCase();

      if (url.pathname === "/api/tasks") {
        return jsonResponse(handlers.tasks ?? []);
      }
      if (url.pathname === "/api/submissions" && method === "GET") {
        if (handlers.onList) return handlers.onList(url);
        return jsonResponse(handlers.submissions ?? []);
      }
      if (url.pathname === "/api/submissions" && method === "POST") {
        const body = init?.body
          ? (JSON.parse(String(init.body)) as Record<string, unknown>)
          : {};
        if (handlers.onCreate) return handlers.onCreate(body);
        return jsonResponse(
          makeSubmission({
            task_name: String(body.task_name ?? "reports.nightly"),
          }),
          201,
        );
      }

      const match = url.pathname.match(/^\/api\/submissions\/(.+)$/);
      if (match) {
        const id = decodeURIComponent(match[1]);
        if (method === "DELETE") {
          if (handlers.onCancel) return handlers.onCancel(id);
          return jsonResponse(
            makeSubmission({ id, invocation_id: id, status: "cancelled" }),
          );
        }
        if (handlers.onGet) return handlers.onGet(id);
        return jsonResponse(
          handlers.submissions?.find((item) => item.id === id) ??
            makeSubmission({ id, invocation_id: id }),
        );
      }

      throw new Error(`Unexpected request: ${method} ${raw}`);
    },
  );
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}
