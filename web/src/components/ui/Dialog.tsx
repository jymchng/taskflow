import { X } from "lucide-react";
import {
  useEffect,
  useId,
  useRef,
  type MouseEvent,
  type ReactNode,
  type RefObject,
} from "react";
import { createPortal } from "react-dom";

import { cn } from "@/lib/cn";
import { focusPageHeading } from "@/lib/page-focus";

export interface DialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title?: string;
  description?: string;
  /** Required when no visible title is rendered. */
  ariaLabel?: string;
  children: ReactNode;
  footer?: ReactNode;
  className?: string;
  hideCloseButton?: boolean;
  /** Element to focus when the dialog opens; defaults to the panel itself. */
  initialFocusRef?: RefObject<HTMLElement>;
}

const FOCUSABLE =
  'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

/**
 * Accessible modal: labelled, focus moved in and trapped, Escape closes,
 * background scroll locked, focus restored on close.
 */
export function Dialog({
  open,
  onOpenChange,
  title,
  description,
  ariaLabel,
  children,
  footer,
  className,
  hideCloseButton = false,
  initialFocusRef,
}: DialogProps) {
  const panelRef = useRef<HTMLDivElement>(null);
  const titleId = useId();
  const descriptionId = useId();

  // Callers often pass an inline onOpenChange. Reading it through a ref keeps
  // the effect below tied to opening and closing; re-running it on every parent
  // render would move focus out of the dialog and back to the panel.
  const onOpenChangeRef = useRef(onOpenChange);
  useEffect(() => {
    onOpenChangeRef.current = onOpenChange;
  }, [onOpenChange]);

  useEffect(() => {
    if (!open) return;

    const previouslyFocused = document.activeElement as HTMLElement | null;
    const originalOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";

    // Wait a frame so the portal content exists before moving focus.
    const frame = window.requestAnimationFrame(() =>
      (initialFocusRef?.current ?? panelRef.current)?.focus(),
    );

    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.preventDefault();
        onOpenChangeRef.current(false);
        return;
      }
      if (event.key !== "Tab" || !panelRef.current) return;

      const focusable = Array.from(
        panelRef.current.querySelectorAll<HTMLElement>(FOCUSABLE),
      ).filter((element) => !element.hasAttribute("aria-hidden"));
      if (focusable.length === 0) {
        event.preventDefault();
        return;
      }
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      const active = document.activeElement;

      if (event.shiftKey && (active === first || active === panelRef.current)) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && active === last) {
        event.preventDefault();
        first.focus();
      }
    };

    document.addEventListener("keydown", onKeyDown);
    return () => {
      window.cancelAnimationFrame(frame);
      document.removeEventListener("keydown", onKeyDown);
      document.body.style.overflow = originalOverflow;
      if (!previouslyFocused || previouslyFocused === document.body) return;
      previouslyFocused.focus();
      // The opener can be gone or disabled by what the dialog confirmed.
      if (document.activeElement === document.body) focusPageHeading();
    };
  }, [open, initialFocusRef]);

  if (!open) return null;

  const closeFromBackdrop = (event: MouseEvent<HTMLDivElement>) => {
    if (event.target === event.currentTarget) onOpenChange(false);
  };

  return createPortal(
    <div className="fixed inset-0 z-50 overflow-y-auto">
      <div
        aria-hidden="true"
        onClick={closeFromBackdrop}
        className="fixed inset-0 animate-fade-in bg-canvas/70 backdrop-blur-[2px]"
      />
      <div className="relative mx-auto flex min-h-full w-full max-w-lg items-center justify-center p-4">
        <div
          ref={panelRef}
          role="dialog"
          aria-modal="true"
          aria-labelledby={title ? titleId : undefined}
          aria-label={title ? undefined : ariaLabel}
          aria-describedby={description ? descriptionId : undefined}
          tabIndex={-1}
          className={cn(
            "relative w-full animate-pop-in rounded-xl border border-line bg-surface shadow-dialog",
            "focus:outline-none",
            className,
          )}
        >
          {(title || !hideCloseButton) && (
            <div className="flex items-start justify-between gap-4 px-5 pb-3 pt-5">
              <div className="flex flex-col gap-1">
                {title && (
                  <h2 id={titleId} className="text-lg font-semibold tracking-tight text-ink">
                    {title}
                  </h2>
                )}
                {description && (
                  <p id={descriptionId} className="text-sm text-muted">
                    {description}
                  </p>
                )}
              </div>
              {!hideCloseButton && (
                <button
                  type="button"
                  onClick={() => onOpenChange(false)}
                  aria-label="Close dialog"
                  className="-mr-1 -mt-1 inline-flex size-8 shrink-0 items-center justify-center rounded-md text-muted transition-colors hover:bg-surface-2 hover:text-ink"
                >
                  <X aria-hidden="true" className="size-4" />
                </button>
              )}
            </div>
          )}
          <div className={cn("px-5", title || !hideCloseButton ? "pb-5" : "py-5")}>
            {children}
          </div>
          {footer && (
            <div className="flex items-center justify-end gap-2 border-t border-line px-5 py-3">
              {footer}
            </div>
          )}
        </div>
      </div>
    </div>,
    document.body,
  );
}
