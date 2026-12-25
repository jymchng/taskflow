import { useCallback, useEffect } from "react";

import { addLeaveGuard, confirmLeave } from "@/lib/navigation-guard";

/**
 * Guard for unsaved form state. Covers:
 * - full page unloads (reload, close tab) through `beforeunload`;
 * - in-app link navigation through a capture-phase click listener, which
 *   stops the router's link handler when the user keeps editing;
 * - the command palette, which navigates without a link and asks the shared
 *   leave guard registered here;
 * - browser Back and Forward. They cannot be cancelled, so a declined one is
 *   undone with the opposite step before the router hears of it. Entries keep
 *   their place, and the prompt never repeats by itself.
 *
 * Callers should also confirm from their own Cancel button via
 * `confirmDiscard`.
 */
export function useDirtyGuard(dirty: boolean): {
  confirmDiscard: () => boolean;
} {
  useEffect(() => {
    if (!dirty) return;

    const onBeforeUnload = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      event.returnValue = "";
    };

    const onClick = (event: MouseEvent) => {
      if (
        event.defaultPrevented ||
        event.button !== 0 ||
        event.metaKey ||
        event.ctrlKey ||
        event.shiftKey ||
        event.altKey
      ) {
        return;
      }
      const target = event.target;
      if (!(target instanceof Element)) return;
      const anchor = target.closest<HTMLAnchorElement>("a[href]");
      if (!anchor) return;
      if (anchor.target === "_blank" || anchor.hasAttribute("download")) return;

      let url: URL;
      try {
        url = new URL(anchor.href, window.location.href);
      } catch {
        return;
      }
      if (url.origin !== window.location.origin) return;
      if (
        url.pathname === window.location.pathname &&
        url.search === window.location.search
      ) {
        return;
      }

      if (!confirmLeave()) {
        event.preventDefault();
        event.stopPropagation();
      }
    };

    // React Router numbers its history entries. `useBlocker` does the same
    // with them, but needs a data router.
    const entryIndex = () =>
      (window.history.state as { idx?: number } | null)?.idx;
    const { pathname, search } = window.location;
    let index = entryIndex();

    const onPopState = (event: PopStateEvent) => {
      const next = entryIndex();
      if (
        window.location.pathname === pathname &&
        window.location.search === search
      ) {
        index = next;
        return;
      }
      // Without both positions the step could not be undone.
      if (index === undefined || next === undefined || next === index) return;
      if (confirmLeave()) {
        // The page can stay mounted while the next one loads: ask only once.
        index = undefined;
        return;
      }
      event.stopImmediatePropagation();
      window.history.go(index - next);
    };

    const removeLeaveGuard = addLeaveGuard();
    // Capture, to run before the router's own listener.
    window.addEventListener("popstate", onPopState, true);
    window.addEventListener("beforeunload", onBeforeUnload);
    document.addEventListener("click", onClick, true);
    return () => {
      removeLeaveGuard();
      window.removeEventListener("popstate", onPopState, true);
      window.removeEventListener("beforeunload", onBeforeUnload);
      document.removeEventListener("click", onClick, true);
    };
  }, [dirty]);

  return {
    confirmDiscard: useCallback(() => {
      if (!dirty) return true;
      return window.confirm("Discard unsaved changes?");
    }, [dirty]),
  };
}
