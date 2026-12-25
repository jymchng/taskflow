/**
 * Leave-page confirmation shared by links, programmatic navigation and browser
 * Back and Forward. A form with unsaved changes registers a guard; code that
 * calls `navigate()` on the user's behalf from outside that form asks
 * `confirmLeave()` first.
 */
const guards = new Set<symbol>();

/** The guarded page's history entry; null when nothing is unsaved. */
let guarded: { page: string; index?: number } | null = null;

const currentPage = () => window.location.pathname + window.location.search;

/** React Router numbers its history entries in `history.state`. */
const entryIndex = () =>
  (window.history.state as { idx?: number } | null)?.idx;

/** Ask before leaving until the returned function is called. */
export function addLeaveGuard(): () => void {
  const guard = Symbol("leave-guard");
  if (guards.size === 0) guarded = { page: currentPage(), index: entryIndex() };
  guards.add(guard);
  return () => {
    guards.delete(guard);
    if (guards.size === 0) guarded = null;
  };
}

/** True when nothing is unsaved or the user agrees to discard it. */
export function confirmLeave(): boolean {
  return (
    guards.size === 0 ||
    window.confirm("You have unsaved changes. Leave this page and discard them?")
  );
}

/** Step back to the guarded page's entry after a declined Back or Forward. */
export function returnToGuardedPage(): void {
  const here = entryIndex();
  if (!guarded || currentPage() === guarded.page) return;
  if (guarded.index === undefined || here === undefined) return;
  window.history.go(guarded.index - here);
}

/**
 * Back and Forward cannot be cancelled: a declined step is undone with the
 * opposite one, before the router hears of it, so every entry keeps its place.
 * `useBlocker` works the same way, but needs a data router.
 *
 * This listener must be added before the router's. Browsers call listeners on
 * `window` in that order, capturing or not, and once the router has run, the
 * form is gone. So it is added on import, which the app shell does, and not
 * when a form becomes dirty.
 */
window.addEventListener("popstate", (event) => {
  if (!guarded) return;
  const next = entryIndex();
  if (currentPage() === guarded.page) {
    guarded.index = next;
    return;
  }
  const { index } = guarded;
  // Without both positions the step could not be undone.
  if (index === undefined || next === undefined || next === index) return;
  if (confirmLeave()) {
    // The form can stay mounted while the next page loads: ask only once.
    guarded = null;
    return;
  }
  event.stopImmediatePropagation();
  returnToGuardedPage();
});
