import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  clearApiToken,
  getApiToken,
  isApiTokenRemembered,
  isAuthRequired,
  markAuthRequired,
  saveApiToken,
  subscribeAuthRequired,
} from "@/lib/api-token";

const KEY = "taskflow-api-token";

beforeEach(() => {
  clearApiToken();
  markAuthRequired(false);
});

afterEach(() => {
  clearApiToken();
  markAuthRequired(false);
});

describe("api token storage", () => {
  it("keeps the token for the tab by default", () => {
    saveApiToken("  secret  ");

    expect(sessionStorage.getItem(KEY)).toBe("secret");
    expect(localStorage.getItem(KEY)).toBeNull();
    expect(getApiToken()).toBe("secret");
    expect(isApiTokenRemembered()).toBe(false);
  });

  it("uses localStorage only when remembering is requested", () => {
    saveApiToken("secret", { remember: true });

    expect(localStorage.getItem(KEY)).toBe("secret");
    expect(sessionStorage.getItem(KEY)).toBeNull();
    expect(getApiToken()).toBe("secret");
    expect(isApiTokenRemembered()).toBe(true);
  });

  it("clears both stores", () => {
    saveApiToken("a", { remember: true });
    saveApiToken("b");

    clearApiToken();

    expect(localStorage.getItem(KEY)).toBeNull();
    expect(sessionStorage.getItem(KEY)).toBeNull();
    expect(getApiToken()).toBeNull();
    expect(isApiTokenRemembered()).toBe(false);
  });

  it("ignores empty input", () => {
    saveApiToken("   ");

    expect(getApiToken()).toBeNull();
  });
});

describe("auth-required signal", () => {
  it("notifies subscribers only when the state changes", () => {
    const listener = vi.fn();
    const unsubscribe = subscribeAuthRequired(listener);

    markAuthRequired();
    expect(isAuthRequired()).toBe(true);
    expect(listener).toHaveBeenCalledTimes(1);

    markAuthRequired();
    expect(listener).toHaveBeenCalledTimes(1);

    markAuthRequired(false);
    expect(isAuthRequired()).toBe(false);
    expect(listener).toHaveBeenCalledTimes(2);

    unsubscribe();
    markAuthRequired(true);
    expect(listener).toHaveBeenCalledTimes(2);
  });
});
