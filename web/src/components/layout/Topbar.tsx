import { Menu, Search } from "lucide-react";

import { Breadcrumbs } from "@/components/layout/Breadcrumbs";
import { ThemeToggle } from "@/components/layout/ThemeToggle";

export interface TopbarProps {
  onOpenNav: () => void;
  onOpenCommand: () => void;
}

export function Topbar({ onOpenNav, onOpenCommand }: TopbarProps) {
  return (
    <header className="sticky top-0 z-30 flex h-topbar items-center gap-3 border-b border-line bg-canvas/85 px-4 backdrop-blur sm:px-6">
      <button
        type="button"
        onClick={onOpenNav}
        aria-label="Open navigation"
        className="-ml-1 inline-flex size-8 items-center justify-center rounded-md text-muted transition-colors hover:bg-surface-2 hover:text-ink lg:hidden"
      >
        <Menu aria-hidden="true" className="size-5" />
      </button>

      <Breadcrumbs className="hidden min-w-0 flex-1 sm:block" />

      <div className="flex flex-1 items-center justify-end gap-1.5 sm:flex-none">
        <button
          type="button"
          onClick={onOpenCommand}
          title="Command palette (Ctrl or Cmd + K)"
          aria-label="Open command palette"
          className="inline-flex h-8 items-center gap-2 rounded-md border border-line bg-surface px-2.5 text-sm text-muted transition-colors hover:border-line-strong hover:text-ink"
        >
          <Search aria-hidden="true" className="size-3.5" />
          <span className="hidden sm:inline">Jump to…</span>
          <kbd className="hidden rounded border border-line bg-surface-2 px-1 font-mono text-2xs text-subtle sm:inline">
            ⌘K
          </kbd>
        </button>
        <ThemeToggle />
      </div>
    </header>
  );
}
