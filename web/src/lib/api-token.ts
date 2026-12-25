/**
 * Storage for the web console API token (`TASKFLOW_WEBADMIN_API_TOKEN` on the
 * backend).
 *
 * The token is kept in `sessionStorage` by default: it lives for the tab and
 * disappears when the tab closes. "Remember on this device" moves it to
 * `localStorage`, which survives restarts and is shared by every tab - the UI
 * warns about that before opting in. The token is never logged or rendered
 * back to the user; callers only read it to build the Authorization header.
 */

const STORAGE_KEY = "taskflow-api-token";

type StorageKind = "session" | "local";

function storage(kind: StorageKind): Storage | null {
  try {
    return kind === "session" ? window.sessionStorage : window.localStorage;
  } catch {
    // Storage can be disabled (private mode, policy); treat it as absent.
    return null;
  }
}

function read(kind: StorageKind): string | null {
  try {
    const value = storage(kind)?.getItem(STORAGE_KEY)?.trim();
    return value ? value : null;
  } catch {
    return null;
  }
}

function write(kind: StorageKind, value: string): void {
  try {
    storage(kind)?.setItem(STORAGE_KEY, value);
  } catch {
    // A full or blocked storage should not break the app; the token simply
    // stays in memory for this request cycle.
  }
}

function remove(kind: StorageKind): void {
  try {
    storage(kind)?.removeItem(STORAGE_KEY);
  } catch {
    // Ignore: nothing to clean up when storage is unavailable.
  }
}

/** The effective token: a per-tab override wins over a remembered one. */
export function getApiToken(): string | null {
  return read("session") ?? read("local");
}

/** Whether a token is persisted across browser restarts on this device. */
export function isApiTokenRemembered(): boolean {
  return read("local") !== null;
}

/**
 * Store the token, replacing any previous value. Empty input clears it.
 * `remember` opts into `localStorage`; the default is this tab only.
 */
export function saveApiToken(
  token: string,
  { remember = false }: { remember?: boolean } = {},
): void {
  const value = token.trim();
  clearApiToken();
  if (!value) return;
  write(remember ? "local" : "session", value);
}

/** Forget the token in this tab and on this device. */
export function clearApiToken(): void {
  remove("session");
  remove("local");
}

/* ---------------------------------------------------------------------- */
/* "Authentication required" signal                                       */
/* ---------------------------------------------------------------------- */

type Listener = () => void;

const listeners = new Set<Listener>();
let authRequired = false;

/**
 * Record that the API rejected the console's credentials. The banner reads
 * this through `useSyncExternalStore`; the API client clears it once the API
 * accepts the token.
 */
export function markAuthRequired(required = true): void {
  if (authRequired === required) return;
  authRequired = required;
  for (const listener of listeners) listener();
}

export function isAuthRequired(): boolean {
  return authRequired;
}

export function subscribeAuthRequired(listener: Listener): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}
