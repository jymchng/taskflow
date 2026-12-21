import { ExternalLink } from "lucide-react";
import { NavLink } from "react-router-dom";

import { cn } from "@/lib/cn";
import { primaryNav, systemNav, type NavItem } from "@/lib/navigation";

function NavEntry({
  item,
  onNavigate,
}: {
  item: NavItem;
  onNavigate?: () => void;
}) {
  const Icon = item.icon;
  return (
    <NavLink
      to={item.to}
      end={item.end}
      onClick={onNavigate}
      className={({ isActive }) =>
        cn(
          "group flex items-center gap-2.5 rounded-md px-2.5 py-2 text-sm font-medium transition-colors",
          isActive
            ? "bg-accent-soft text-accent"
            : "text-muted hover:bg-surface-2 hover:text-ink",
        )
      }
    >
      {({ isActive }) => (
        <>
          <Icon
            aria-hidden="true"
            className={cn(
              "size-4 shrink-0",
              isActive ? "text-accent" : "text-subtle group-hover:text-muted",
            )}
          />
          <span className="truncate">{item.label}</span>
        </>
      )}
    </NavLink>
  );
}

function NavGroup({
  label,
  items,
  onNavigate,
}: {
  label: string;
  items: NavItem[];
  onNavigate?: () => void;
}) {
  return (
    <div className="flex flex-col gap-1">
      <p className="px-2.5 pb-1 text-xs font-medium text-subtle">{label}</p>
      {items.map((item) => (
        <NavEntry key={item.to} item={item} onNavigate={onNavigate} />
      ))}
    </div>
  );
}

/** Sidebar contents, shared by the desktop rail and the mobile drawer. */
export function Sidebar({ onNavigate }: { onNavigate?: () => void }) {
  return (
    <div className="flex h-full flex-col gap-6 p-3">
      <div className="flex flex-col gap-0.5 px-2.5 pt-2">
        <span className="text-lg font-semibold leading-tight tracking-tight text-ink">
          taskflow
        </span>
        <span className="text-xs text-subtle">Scheduler console</span>
      </div>

      <nav aria-label="Primary" className="flex flex-1 flex-col gap-6">
        <NavGroup label="Console" items={primaryNav} onNavigate={onNavigate} />
        <NavGroup label="System" items={systemNav} onNavigate={onNavigate} />
      </nav>

      <div className="flex flex-col gap-1 border-t border-line px-2.5 pt-3 text-xs text-subtle">
        <span className="font-mono">API · /api</span>
        <a
          href="https://github.com/jymchng/taskflow/tree/main/docs"
          target="_blank"
          rel="noreferrer"
          className="inline-flex items-center gap-1 rounded-sm text-muted transition-colors hover:text-ink"
        >
          Documentation
          <ExternalLink aria-hidden="true" className="size-3" />
        </a>
      </div>
    </div>
  );
}
