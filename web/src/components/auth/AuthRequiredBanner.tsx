import { ShieldAlert } from "lucide-react";
import { useSyncExternalStore } from "react";
import { Link } from "react-router-dom";

import { isAuthRequired, subscribeAuthRequired } from "@/lib/api-token";

/**
 * Shown when the API answered 401 (or rejected the token with 403). Disappears
 * on its own after the next request that the API accepts the token for, for
 * example once a valid one is saved in Settings.
 */
export function AuthRequiredBanner() {
  const required = useSyncExternalStore(
    subscribeAuthRequired,
    isAuthRequired,
    () => false,
  );
  if (!required) return null;

  return (
    <div
      role="alert"
      className="flex flex-wrap items-start gap-3 rounded-lg border border-warning/40 bg-warning-soft px-4 py-3"
    >
      <ShieldAlert aria-hidden="true" className="mt-0.5 size-4 shrink-0 text-warning" />
      <div className="min-w-0 flex-1">
        <p className="text-sm font-medium text-ink">
          The API needs an access token
        </p>
        <p className="text-xs text-muted">
          A request was refused. Save a valid token in Settings, then try
          again.
        </p>
      </div>
      <Link
        to="/settings"
        className="rounded-sm text-sm font-medium text-accent underline-offset-4 hover:underline"
      >
        Open Settings
      </Link>
    </div>
  );
}
