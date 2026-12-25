import { X } from "lucide-react";
import { Suspense, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Outlet, useLocation } from "react-router-dom";

import { AuthRequiredBanner } from "@/components/auth/AuthRequiredBanner";
import { CommandPalette } from "@/components/layout/CommandPalette";
import { RouteFallback } from "@/components/layout/RouteFallback";
import { Sidebar } from "@/components/layout/Sidebar";
import { Topbar } from "@/components/layout/Topbar";
import { useRemovedFocus, type PendingPageFocus } from "@/lib/page-focus";

/**
 * Responsive console frame: persistent sidebar on desktop, a drawer on
 * mobile, a sticky topbar with breadcrumbs, and the routed page body.
 */
export function AppShell() {
  const [navOpen, setNavOpen] = useState(false);
  const [commandOpen, setCommandOpen] = useState(false);
  const closeButtonRef = useRef<HTMLButtonElement>(null);
  const drawerRef = useRef<HTMLDivElement>(null);
  const mainRef = useRef<HTMLElement>(null);
  const { pathname } = useLocation();

  // New route: its PageHeader takes focus when it appears. A layout effect
  // runs before that header's own effect; the first load is not a navigation.
  const pageFocus = useRef<PendingPageFocus | null>(null);
  const shownPath = useRef(pathname);
  useLayoutEffect(() => {
    if (shownPath.current === pathname) return;
    shownPath.current = pathname;
    pageFocus.current = {};
  }, [pathname]);
  useRemovedFocus(mainRef);

  // New route: back to the top, and close transient navigation.
  useEffect(() => {
    window.scrollTo(0, 0);
    setNavOpen(false);
    // Still pending: the page is loading. Dialogs have handed focus back now.
    if (pageFocus.current) pageFocus.current.from = document.activeElement;
  }, [pathname]);

  // Global command palette shortcut.
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setCommandOpen((current) => !current);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  // Mobile drawer: focus, Escape and scroll lock.
  useEffect(() => {
    if (!navOpen) return;

    const originalOverflow = document.body.style.overflow;
    const previouslyFocused = document.activeElement as HTMLElement | null;
    document.body.style.overflow = "hidden";
    closeButtonRef.current?.focus();

    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setNavOpen(false);
        return;
      }
      if (event.key !== "Tab" || !drawerRef.current) return;

      const focusable = Array.from(
        drawerRef.current.querySelectorAll<HTMLElement>(
          'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled])',
        ),
      );
      if (focusable.length === 0) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];

      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener("keydown", onKeyDown);

    return () => {
      document.body.style.overflow = originalOverflow;
      document.removeEventListener("keydown", onKeyDown);
      // Return focus to whatever opened the drawer (usually the menu button),
      // unless a new page's heading already has it.
      if (document.activeElement === document.body) previouslyFocused?.focus();
    };
  }, [navOpen]);

  return (
    <div className="min-h-dvh lg:grid lg:grid-cols-[var(--layout-sidebar)_minmax(0,1fr)]">
      <a
        href="#main"
        className="skip-link"
        onClick={(event) => {
          // A "#main" history entry would need a second Back to leave the page.
          event.preventDefault();
          mainRef.current?.focus();
        }}
      >
        Skip to content
      </a>

      <aside className="sticky top-0 hidden h-dvh border-r border-line bg-surface/50 lg:block">
        <Sidebar />
      </aside>

      <div className="flex min-h-dvh min-w-0 flex-col">
        <Topbar
          onOpenNav={() => setNavOpen(true)}
          onOpenCommand={() => setCommandOpen(true)}
        />
        <main
          ref={mainRef}
          id="main"
          tabIndex={-1}
          className="mx-auto flex w-full max-w-content flex-1 flex-col gap-4 px-4 py-6 focus:outline-none sm:px-6 lg:px-8 lg:py-8"
        >
          <AuthRequiredBanner />
          <Suspense fallback={<RouteFallback />}>
            <Outlet context={pageFocus} />
          </Suspense>
        </main>
      </div>

      {navOpen && (
        <div className="fixed inset-0 z-50 lg:hidden">
          <div
            aria-hidden="true"
            onClick={() => setNavOpen(false)}
            className="absolute inset-0 animate-fade-in bg-canvas/70 backdrop-blur-[2px]"
          />
          <div
            ref={drawerRef}
            role="dialog"
            aria-modal="true"
            aria-label="Navigation"
            className="absolute inset-y-0 left-0 flex w-72 max-w-[85%] flex-col border-r border-line bg-surface shadow-dialog"
          >
            <div className="flex items-center justify-end p-2">
              <button
                ref={closeButtonRef}
                type="button"
                onClick={() => setNavOpen(false)}
                aria-label="Close navigation"
                className="inline-flex size-8 items-center justify-center rounded-md text-muted transition-colors hover:bg-surface-2 hover:text-ink"
              >
                <X aria-hidden="true" className="size-4" />
              </button>
            </div>
            <div className="min-h-0 flex-1 overflow-y-auto">
              <Sidebar onNavigate={() => setNavOpen(false)} />
            </div>
          </div>
        </div>
      )}

      <CommandPalette open={commandOpen} onOpenChange={setCommandOpen} />
    </div>
  );
}
