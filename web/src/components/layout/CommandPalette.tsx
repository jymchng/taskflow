import { CornerDownLeft } from "lucide-react";
import { useEffect, useMemo, useRef, useState, type KeyboardEvent } from "react";
import { useLocation, useNavigate } from "react-router-dom";

import { Dialog, Input } from "@/components/ui";
import { cn } from "@/lib/cn";
import { commandItems } from "@/lib/navigation";
import { confirmLeave } from "@/lib/navigation-guard";

export interface CommandPaletteProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

/**
 * Keyboard-first navigation (Ctrl/Cmd + K). Filter with text, move with the
 * arrow keys, open with Enter.
 */
export function CommandPalette({ open, onOpenChange }: CommandPaletteProps) {
  const navigate = useNavigate();
  const { pathname, search } = useLocation();
  const inputRef = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState("");
  const [active, setActive] = useState(0);

  useEffect(() => {
    if (open) {
      setQuery("");
      setActive(0);
    }
  }, [open]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return commandItems;
    return commandItems.filter((item) =>
      `${item.label} ${item.description}`.toLowerCase().includes(needle),
    );
  }, [query]);

  useEffect(() => {
    setActive(0);
  }, [query]);

  // The list scrolls, so keep the option chosen with the keyboard on screen.
  useEffect(() => {
    if (!open) return;
    document
      .getElementById(`command-item-${active}`)
      ?.scrollIntoView?.({ block: "nearest" });
  }, [open, active]);

  const choose = (to: string) => {
    onOpenChange(false);
    // Like links: the page already open is not a departure.
    if (to === pathname + search || confirmLeave()) navigate(to);
  };

  const onKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setActive((current) => (filtered.length ? (current + 1) % filtered.length : 0));
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      setActive((current) =>
        filtered.length ? (current - 1 + filtered.length) % filtered.length : 0,
      );
    } else if (event.key === "Enter") {
      event.preventDefault();
      const item = filtered[active];
      if (item) choose(item.to);
    }
  };

  return (
    <Dialog
      open={open}
      onOpenChange={onOpenChange}
      title="Jump to"
      description="Pages, schedules and settings."
      className="max-w-md"
      initialFocusRef={inputRef}
    >
      <div className="flex flex-col gap-2">
        <Input
          ref={inputRef}
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          onKeyDown={onKeyDown}
          placeholder="Search destinations…"
          aria-label="Search destinations"
          role="combobox"
          aria-expanded={filtered.length > 0}
          aria-controls="command-list"
          aria-activedescendant={
            filtered[active] ? `command-item-${active}` : undefined
          }
          autoComplete="off"
          spellCheck={false}
        />

        <ul
          id="command-list"
          role="listbox"
          aria-label="Destinations"
          className="max-h-72 overflow-y-auto"
        >
          {filtered.map((item, index) => {
            const Icon = item.icon;
            const isActive = index === active;
            return (
              <li
                key={item.to}
                id={`command-item-${index}`}
                role="option"
                aria-selected={isActive}
                onClick={() => choose(item.to)}
                onMouseMove={() => setActive(index)}
                className={cn(
                  "flex cursor-pointer items-center gap-3 rounded-md px-2.5 py-2 text-left transition-colors",
                  isActive ? "bg-surface-2 text-ink" : "text-muted",
                )}
              >
                <Icon
                  aria-hidden="true"
                  className={cn(
                    "size-4 shrink-0",
                    isActive ? "text-accent" : "text-subtle",
                  )}
                />
                <span className="flex min-w-0 flex-col">
                  <span className="truncate text-sm font-medium">
                    {item.label}
                  </span>
                  <span className="truncate text-xs text-subtle">
                    {item.description}
                  </span>
                </span>
                {isActive && (
                  <CornerDownLeft
                    aria-hidden="true"
                    className="ml-auto size-3.5 shrink-0 text-subtle"
                  />
                )}
              </li>
            );
          })}
        </ul>
        {filtered.length === 0 && (
          <p
            role="status"
            className="px-3 py-8 text-center text-sm text-muted"
          >
            No matches for “{query}”.
          </p>
        )}
      </div>
    </Dialog>
  );
}
