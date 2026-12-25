import { useCallback, useEffect } from "react";

import { leavesToAddToken } from "@/lib/kept-draft";
import {
  addLeaveGuard,
  confirmLeave,
  returnToGuardedPage,
} from "@/lib/navigation-guard";

/**
 * Guard for unsaved form state. Covers:
 * - full page unloads (reload, close tab) through `beforeunload`;
 * - in-app link navigation through a capture-phase click listener, which
 *   stops the router's link handler when the user keeps editing;
 * - the command palette, which navigates without a link and asks the shared
 *   leave guard registered here;
 * - browser Back and Forward, through the same leave guard.
 *
 * The link to Settings after a missing API token is not guarded: forms keep
 * their input for that trip with `useKeepDraft`.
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
      // A second quick Back that would leave the console cancels the undo of
      // the first. This runs if the user stays, and does nothing when at home.
      window.setTimeout(returnToGuardedPage, 100);
    };

    const onClick = (event: MouseEvent) => {
      if (
        event.defaultPrevented ||
        event.button !== 0 ||
        event.metaKey ||
        event.ctrlKey ||
        event.shiftKey ||
        event.altKey ||
        leavesToAddToken(event)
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

    const removeLeaveGuard = addLeaveGuard();
    window.addEventListener("beforeunload", onBeforeUnload);
    document.addEventListener("click", onClick, true);
    return () => {
      removeLeaveGuard();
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
