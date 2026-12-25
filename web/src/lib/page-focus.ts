import { useEffect, useRef, type MutableRefObject, type RefObject } from "react";
import { useOutletContext } from "react-router-dom";

/**
 * Where keyboard focus goes when the control that had it is gone. The rule,
 * and the reasons for it, are in `web/docs/focus.md`.
 */

/** A navigation whose page has not shown its heading yet. */
export interface PendingPageFocus {
  /** What had focus once the navigation settled; unset until then. */
  from?: Element | null;
}

export type PageFocusRef = MutableRefObject<PendingPageFocus | null>;

/** Focus the heading of the page on screen. */
export function focusPageHeading(): void {
  document.querySelector<HTMLElement>("main h1")?.focus();
}

/** Give a page's heading the focus once, when it appears after a navigation. */
export function usePageHeadingFocus(): RefObject<HTMLHeadingElement> {
  const ref = useRef<HTMLHeadingElement>(null);
  const pending = useOutletContext<PageFocusRef | null>();

  // Every render: the shell sets `pending` before the new page's effects run.
  useEffect(() => {
    const navigation = pending?.current;
    if (!pending || !navigation) return;
    pending.current = null;
    // A page that loads slowly must not take focus from a user who moved on.
    const active = document.activeElement;
    if (
      navigation.from === undefined ||
      active === navigation.from ||
      active === document.body
    ) {
      // The shell already scrolled to the top.
      ref.current?.focus({ preventScroll: true });
    }
  });

  return ref;
}

/**
 * Focus the page heading when an update inside `<main>` removes the focused
 * element, such as the row of a deleted schedule.
 */
export function useRemovedFocus(main: RefObject<HTMLElement>): void {
  useEffect(() => {
    if (!main.current) return;
    let last: Element | null = null;
    const onFocusIn = (event: FocusEvent) => {
      last = event.target as Element;
    };
    // Clicking empty space gives focus up on purpose.
    const onPointerDown = () => {
      last = null;
    };
    const observer = new MutationObserver(() => {
      if (!last || last.isConnected) return;
      last = null;
      if (document.activeElement === document.body) focusPageHeading();
    });

    document.addEventListener("focusin", onFocusIn);
    document.addEventListener("pointerdown", onPointerDown);
    observer.observe(main.current, { childList: true, subtree: true });
    return () => {
      document.removeEventListener("focusin", onFocusIn);
      document.removeEventListener("pointerdown", onPointerDown);
      observer.disconnect();
    };
  }, [main]);
}
