import { Moon, Sun } from "lucide-react";

import { useTheme } from "@/providers/theme";

/** One-tap light/dark switch; the full three-way choice lives in Settings. */
export function ThemeToggle() {
  const { resolved, setPreference } = useTheme();
  const next = resolved === "dark" ? "light" : "dark";
  const Icon = resolved === "dark" ? Sun : Moon;

  return (
    <button
      type="button"
      onClick={() => setPreference(next)}
      aria-label={`Switch to ${next} theme`}
      title={`Switch to ${next} theme`}
      className="inline-flex size-8 items-center justify-center rounded-md text-muted transition-colors hover:bg-surface-2 hover:text-ink"
    >
      <Icon aria-hidden="true" className="size-4" />
    </button>
  );
}
