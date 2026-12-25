import { getApiToken, markAuthRequired } from "@/lib/api-token";
import type {
  ApiErrorShape,
  Health,
  RegisteredTask,
  Run,
  RunFilters,
  RunPage,
  Schedule,
  ScheduleCreate,
  ScheduleFilters,
  SchedulePage,
  ScheduleUpdate,
  Stats,
  Submission,
  SubmissionCreate,
  SubmissionFilters,
  WorkflowFilters,
  WorkflowGraph,
  WorkflowPage,
} from "@/types/api";

/**
 * Base URL for the admin API. Defaults to the relative `/api` prefix, which
 * Vite proxies to http://localhost:8000 in development and which production
 * deployments can serve behind the same origin. Override with
 * VITE_API_BASE_URL when the console is hosted separately.
 */
export const API_BASE_URL = (
  import.meta.env.VITE_API_BASE_URL ?? "/api"
).replace(/\/+$/, "");

/** A normalized API failure: always {code, message, hint?} for the UI. */
export class ApiClientError extends Error {
  readonly code: string;
  readonly hint?: string;
  readonly status: number;
  /** Refused for its credentials: a (valid) API token is needed. */
  readonly needsToken: boolean;

  constructor(init: {
    code: string;
    message: string;
    hint?: string;
    status?: number;
    needsToken?: boolean;
  }) {
    super(init.message);
    this.name = "ApiClientError";
    this.code = init.code;
    this.hint = init.hint;
    this.status = init.status ?? 0;
    this.needsToken = init.needsToken ?? false;
  }

  toShape(): ApiErrorShape {
    return {
      code: this.code,
      message: this.message,
      ...(this.hint ? { hint: this.hint } : {}),
      ...(this.needsToken ? { needsToken: true } : {}),
    };
  }
}

const STATUS_FALLBACK: Record<number, { code: string; message: string }> = {
  400: { code: "invalid_request", message: "The request was rejected." },
  401: { code: "unauthorized", message: "Authentication is required." },
  403: { code: "forbidden", message: "You are not allowed to do that." },
  404: { code: "not_found", message: "The requested resource was not found." },
  409: { code: "conflict", message: "The request conflicts with the current state." },
  422: { code: "validation_error", message: "The request failed validation." },
  429: { code: "rate_limited", message: "Too many requests. Try again shortly." },
  500: { code: "server_error", message: "The taskflow API hit an internal error." },
  502: { code: "backend_unavailable", message: "The taskflow API is unavailable." },
  503: { code: "backend_unavailable", message: "The taskflow API is unavailable." },
  504: { code: "backend_unavailable", message: "The taskflow API timed out." },
};

interface ErrorBody {
  error?: Partial<ApiErrorShape> | null;
  detail?: unknown;
}

function messageFromDetail(detail: unknown): string | undefined {
  if (typeof detail === "string") return detail;
  if (Array.isArray(detail)) {
    const messages = detail
      .map((item) =>
        item && typeof item === "object" && "msg" in item
          ? String((item as { msg: unknown }).msg)
          : null,
      )
      .filter((message): message is string => Boolean(message));
    if (messages.length > 0) return messages.join("; ");
  }
  return undefined;
}

async function toApiError(response: Response): Promise<ApiClientError> {
  let body: ErrorBody | null = null;
  try {
    body = (await response.json()) as ErrorBody;
  } catch {
    body = null;
  }

  const normalized = body?.error;
  // 401 always means credentials are needed; the backend answers 403 with
  // `invalid_token` when a token is present but wrong. Its own message is
  // written for scripts, so say what to do in the console instead.
  const wrong = normalized?.code === "invalid_token";
  if (response.status === 401 || wrong) {
    return new ApiClientError({
      code: normalized?.code ?? "unauthorized",
      message: wrong
        ? "Refused: the API token is invalid. Replace it in Settings."
        : "Refused: an API token is needed. Add it in Settings.",
      status: response.status,
      needsToken: true,
    });
  }

  if (normalized && typeof normalized === "object") {
    return new ApiClientError({
      code: normalized.code ?? "request_failed",
      message: normalized.message ?? "The request failed.",
      hint: normalized.hint ?? undefined,
      status: response.status,
    });
  }

  const fallback = STATUS_FALLBACK[response.status] ?? {
    code: "request_failed",
    message: `The request failed with status ${response.status}.`,
  };

  // FastAPI's default HTTPException shape is {detail: "..."} or a validation
  // array; surface it instead of hiding the real reason behind a generic code.
  const detail = messageFromDetail(body?.detail);
  return new ApiClientError({
    code: fallback.code,
    message: detail ?? fallback.message,
    status: response.status,
  });
}

type QueryValue = string | number | boolean | null | undefined;

interface RequestOptions extends Omit<RequestInit, "body"> {
  body?: unknown;
  query?: Record<string, QueryValue>;
}

function buildQuery(query?: Record<string, QueryValue>): string {
  if (!query) return "";
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (value === undefined || value === null || value === "") continue;
    params.set(key, String(value));
  }
  const serialized = params.toString();
  return serialized ? `?${serialized}` : "";
}

/** What the last request rejected for its credentials was; see below. */
let rejectedCheck: string | undefined;

/**
 * Which check of the credentials a request goes through. The backend checks
 * the token for every change and for all of /submissions, so one success there
 * proves the token good for all of them. Other reads prove nothing about it
 * and only count for themselves (a proxy in front may guard them).
 */
function credentialCheck(path: string, method = "GET"): string {
  const resource = path.split(/[/?]/)[1] ?? "";
  return method !== "GET" || resource === "submissions" ? "token" : resource;
}

async function request<T>(
  path: string,
  { body, query, headers, ...init }: RequestOptions = {},
): Promise<T> {
  const url = `${API_BASE_URL}${path}${buildQuery(query)}`;
  // Read the token per request so saving or clearing it applies immediately.
  const token = getApiToken();
  const check = credentialCheck(path, init.method);

  let response: Response;
  try {
    response = await fetch(url, {
      ...init,
      headers: {
        Accept: "application/json",
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
        ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
        ...headers,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new ApiClientError({
      code: "network_error",
      message: "Can't reach the taskflow API.",
      hint: "Check that the backend is running and that /api is reachable from this origin.",
    });
  }

  if (!response.ok) {
    const error = await toApiError(response);
    if (error.needsToken) {
      rejectedCheck = check;
      markAuthRequired();
    }
    throw error;
  }

  // A success elsewhere (the health poll, or reading the schedules after a
  // change to one was refused) says nothing about the token.
  if (check === "token" || check === rejectedCheck) {
    markAuthRequired(false);
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  if (!text) {
    return undefined as T;
  }

  try {
    return JSON.parse(text) as T;
  } catch {
    throw new ApiClientError({
      code: "invalid_response",
      message: "The API returned a response that isn't valid JSON.",
      status: response.status,
    });
  }
}

function resourceId(id: string): string {
  return encodeURIComponent(id);
}

/** Typed client for the shared admin API contract. */
export const api = {
  health: (signal?: AbortSignal) =>
    request<Health>("/health", { signal }),

  tasks: (signal?: AbortSignal) =>
    request<RegisteredTask[]>("/tasks", { signal }),

  stats: (signal?: AbortSignal) => request<Stats>("/stats", { signal }),

  schedules: {
    list: (filters: ScheduleFilters = {}, signal?: AbortSignal) =>
      request<SchedulePage>("/schedules", { query: filters, signal }),

    get: (id: string, signal?: AbortSignal) =>
      request<Schedule>(`/schedules/${resourceId(id)}`, { signal }),

    create: (input: ScheduleCreate) =>
      request<Schedule>("/schedules", { method: "POST", body: input }),

    update: (id: string, input: ScheduleUpdate) =>
      request<Schedule>(`/schedules/${resourceId(id)}`, {
        method: "PATCH",
        body: input,
      }),

    remove: (id: string) =>
      request<void>(`/schedules/${resourceId(id)}`, { method: "DELETE" }),

    pause: (id: string) =>
      request<Schedule>(`/schedules/${resourceId(id)}/pause`, {
        method: "POST",
      }),

    resume: (id: string) =>
      request<Schedule>(`/schedules/${resourceId(id)}/resume`, {
        method: "POST",
      }),

    runNow: (id: string) =>
      request<Run>(`/schedules/${resourceId(id)}/run-now`, { method: "POST" }),
  },

  runs: {
    list: (filters: RunFilters = {}, signal?: AbortSignal) =>
      request<RunPage>("/runs", { query: filters, signal }),

    get: (id: string, signal?: AbortSignal) =>
      request<Run>(`/runs/${resourceId(id)}`, { signal }),
  },

  workflows: {
    list: (filters: WorkflowFilters = {}, signal?: AbortSignal) =>
      request<WorkflowPage>("/workflows", { query: filters, signal }),

    graph: (id: string, signal?: AbortSignal) =>
      request<WorkflowGraph>(`/workflows/${resourceId(id)}/graph`, { signal }),
  },

  submissions: {
    /** Recent submissions, newest first. The API returns a bare array. */
    list: (filters: SubmissionFilters = {}, signal?: AbortSignal) =>
      request<Submission[]>("/submissions", {
        query: {
          status: filters.status,
          task: filters.task,
          limit: filters.limit,
          offset: filters.offset,
        },
        signal,
      }),

    get: (id: string, signal?: AbortSignal) =>
      request<Submission>(`/submissions/${resourceId(id)}`, { signal }),

    submit: (input: SubmissionCreate) =>
      request<Submission>("/submissions", { method: "POST", body: input }),

    /** Cancel a submission that has not started; a terminal one is 409. */
    cancel: (id: string) =>
      request<Submission>(`/submissions/${resourceId(id)}`, {
        method: "DELETE",
      }),
  },
};

/** Turn any thrown value into the shape the UI renders. */
export function normalizeError(error: unknown): ApiErrorShape {
  if (error instanceof ApiClientError) return error.toShape();
  if (error instanceof Error) {
    return { code: "unexpected_error", message: error.message };
  }
  return {
    code: "unexpected_error",
    message: "Something went wrong while talking to the taskflow API.",
  };
}
