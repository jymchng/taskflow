/**
 * Leave-page confirmation shared by links and programmatic navigation. A form
 * with unsaved changes registers a guard; code that calls `navigate()` on the
 * user's behalf from outside that form asks `confirmLeave()` first.
 */
const guards = new Set<symbol>();

/** Ask before leaving until the returned function is called. */
export function addLeaveGuard(): () => void {
  const guard = Symbol("leave-guard");
  guards.add(guard);
  return () => {
    guards.delete(guard);
  };
}

/** True when nothing is unsaved or the user agrees to discard it. */
export function confirmLeave(): boolean {
  return (
    guards.size === 0 ||
    window.confirm("You have unsaved changes. Leave this page and discard them?")
  );
}
