import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  ApiClientError,
  api,
  normalizeError,
} from "@/lib/api";
import {
  clearApiToken,
  isAuthRequired,
  markAuthRequired,
  saveApiToken,
} from "@/lib/api-token";

beforeEach(() => {
  clearApiToken();
  markAuthRequired(false);
});

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function mockFetch(response: Response | Promise<Response>) {
  const fetchMock = vi.fn().mockResolvedValue(response);
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

function mockRejectedFetch(error: unknown) {
  const fetchMock = vi.fn().mockRejectedValue(error);
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

describe("api request handling", () => {
  it("parses a successful JSON response", async () => {
    const fetchMock = mockFetch(jsonResponse({ status: "ok", version: "1.0" }));

    await expect(api.health()).resolves.toEqual({
      status: "ok",
      version: "1.0",
    });
    expect(fetchMock).toHaveBeenCalledWith(
      "/api/health",
      expect.objectContaining({
        headers: expect.objectContaining({ Accept: "application/json" }),
      }),
    );
  });

  it("resolves undefined for 204 and empty bodies", async () => {
    mockFetch(new Response(null, { status: 204 }));
    await expect(api.schedules.remove("s1")).resolves.toBeUndefined();

    mockFetch(new Response("", { status: 200 }));
    await expect(api.schedules.remove("s1")).resolves.toBeUndefined();
  });

  it("serializes JSON bodies and the content type header", async () => {
    const fetchMock = mockFetch(jsonResponse({ id: "s1" }));

    await api.schedules.create({
      task_name: "reports.nightly",
      trigger: { kind: "interval", seconds: 60 },
    });

    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe("/api/schedules");
    expect(init.method).toBe("POST");
    expect(init.headers).toMatchObject({ "Content-Type": "application/json" });
    expect(JSON.parse(String(init.body))).toEqual({
      task_name: "reports.nightly",
      trigger: { kind: "interval", seconds: 60 },
    });
  });

  it("serializes pagination and filter params, skipping empty values", async () => {
    const fetchMock = mockFetch(
      jsonResponse({ data: [], meta: { limit: 10, offset: 20, total: 0 } }),
    );

    await api.runs.list({
      limit: 10,
      offset: 20,
      status: "failed",
      schedule_id: undefined,
    });

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/runs?limit=10&offset=20&status=failed",
    );
  });

  it("keeps false and zero query values", async () => {
    const fetchMock = mockFetch(
      jsonResponse({ data: [], meta: { limit: 5, offset: 0, total: 0 } }),
    );

    await api.schedules.list({ limit: 0, offset: 0 });

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/schedules?limit=0&offset=0",
    );
  });

  it("encodes resource ids in the path", async () => {
    const fetchMock = mockFetch(jsonResponse({ id: "a b/c" }));

    await api.runs.get("a b/c");

    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/runs/a%20b%2Fc");
  });

  it("sends the stored token as a bearer header", async () => {
    saveApiToken("secret");
    const fetchMock = mockFetch(jsonResponse({ status: "ok", version: "1.0" }));

    await api.health();

    const [, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(init.headers).toMatchObject({ Authorization: "Bearer secret" });
  });

  it("omits the authorization header without a token", async () => {
    const fetchMock = mockFetch(jsonResponse({ status: "ok", version: "1.0" }));

    await api.health();

    const [, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(init.headers).not.toHaveProperty("Authorization");
  });

  it("flags rejected credentials until a request succeeds", async () => {
    mockFetch(
      jsonResponse(
        {
          error: {
            code: "authentication_required",
            message: "this endpoint requires an API token",
          },
        },
        401,
      ),
    );

    await expect(api.health()).rejects.toBeInstanceOf(ApiClientError);
    expect(isAuthRequired()).toBe(true);

    mockFetch(jsonResponse({ status: "ok", version: "1.0" }));
    await api.health();
    expect(isAuthRequired()).toBe(false);
  });

  it("stays flagged while only unprotected endpoints succeed", async () => {
    mockFetch(
      jsonResponse(
        { error: { code: "invalid_token", message: "the API token is invalid" } },
        403,
      ),
    );
    await expect(api.submissions.list()).rejects.toBeInstanceOf(ApiClientError);

    mockFetch(jsonResponse({ status: "ok", version: "1.0" }));
    await api.health();
    expect(isAuthRequired()).toBe(true);

    mockFetch(jsonResponse([]));
    await api.submissions.list();
    expect(isAuthRequired()).toBe(false);
  });

  it("stays flagged after a refused change until the token is accepted", async () => {
    const page = { data: [], meta: { limit: 5, offset: 0, total: 0 } };
    for (const accepted of [
      () => api.schedules.pause("s1"),
      () => api.submissions.list(),
    ]) {
      mockFetch(
        jsonResponse(
          { error: { code: "authentication_required", message: "no token" } },
          401,
        ),
      );
      await expect(api.schedules.runNow("s1")).rejects.toMatchObject({
        needsToken: true,
        message: "Refused: an API token is needed. Add it in Settings.",
      });

      // Reading the same resource needs no token, so it proves nothing.
      mockFetch(jsonResponse(page));
      await api.schedules.list();
      expect(isAuthRequired()).toBe(true);

      mockFetch(jsonResponse([]));
      await accepted();
      expect(isAuthRequired()).toBe(false);
    }
  });
});

describe("api error normalization", () => {
  it("prefers the structured error envelope", async () => {
    mockFetch(
      jsonResponse(
        {
          error: {
            code: "schedule_paused",
            message: "The schedule is paused.",
            hint: "Resume it before running it now.",
          },
        },
        409,
      ),
    );

    const error = await api.schedules.runNow("s1").catch((reason) => reason);

    expect(error).toBeInstanceOf(ApiClientError);
    expect(error).toMatchObject({
      code: "schedule_paused",
      message: "The schedule is paused.",
      hint: "Resume it before running it now.",
      status: 409,
    });
    expect(normalizeError(error)).toEqual({
      code: "schedule_paused",
      message: "The schedule is paused.",
      hint: "Resume it before running it now.",
    });
  });

  it("falls back to the status code when the envelope is absent", async () => {
    mockFetch(jsonResponse({ detail: "Schedule not found" }, 404));

    const error = await api.schedules.get("missing").catch((reason) => reason);

    expect(error).toMatchObject({
      code: "not_found",
      message: "Schedule not found",
      status: 404,
    });
    expect(error.hint).toBeUndefined();
  });

  it("joins FastAPI validation messages", async () => {
    mockFetch(
      jsonResponse(
        {
          detail: [
            { loc: ["query", "limit"], msg: "Input should be positive", type: "greater_than" },
            { loc: ["query", "offset"], msg: "Input should be an integer", type: "int_parsing" },
          ],
        },
        422,
      ),
    );

    const error = await api.runs.list({ limit: -1 }).catch((reason) => reason);

    expect(error).toMatchObject({
      code: "validation_error",
      message: "Input should be positive; Input should be an integer",
      status: 422,
    });
  });

  it("uses a generic message for an unknown status without a body", async () => {
    mockFetch(new Response("teapot", { status: 418 }));

    const error = await api.health().catch((reason) => reason);

    expect(error).toMatchObject({
      code: "request_failed",
      message: "The request failed with status 418.",
      status: 418,
    });
  });

  it("maps common gateway failures to backend_unavailable", async () => {
    mockFetch(new Response("bad gateway", { status: 502 }));

    const error = await api.health().catch((reason) => reason);

    expect(error).toMatchObject({
      code: "backend_unavailable",
      message: "The taskflow API is unavailable.",
      status: 502,
    });
  });

  it("normalizes a network failure", async () => {
    mockRejectedFetch(new TypeError("fetch failed"));

    const error = await api.health().catch((reason) => reason);

    expect(error).toBeInstanceOf(ApiClientError);
    expect(error).toMatchObject({ code: "network_error", status: 0 });
    expect(error.hint).toMatch(/backend is running/);
  });

  it("rejects a success response that is not JSON", async () => {
    mockFetch(new Response("<html>", { status: 200 }));

    const error = await api.health().catch((reason) => reason);

    expect(error).toMatchObject({
      code: "invalid_response",
      status: 200,
    });
  });
});

describe("normalizeError", () => {
  it("keeps ApiClientError shapes", () => {
    const error = new ApiClientError({
      code: "not_found",
      message: "Missing.",
      hint: "Check the id.",
      status: 404,
    });

    expect(normalizeError(error)).toEqual({
      code: "not_found",
      message: "Missing.",
      hint: "Check the id.",
    });
  });

  it("wraps plain errors and unknown values", () => {
    expect(normalizeError(new Error("boom"))).toEqual({
      code: "unexpected_error",
      message: "boom",
    });
    expect(normalizeError("nope")).toEqual({
      code: "unexpected_error",
      message: "Something went wrong while talking to the taskflow API.",
    });
  });
});
