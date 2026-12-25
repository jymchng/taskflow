import { useEffect, useRef, useState } from "react";

import { isAuthRequired } from "@/lib/api-token";

/** Form values set aside while the user adds the API token, by form. */
const drafts = new Map<string, unknown>();

/**
 * Whether a click follows a link to Settings after the API asked for a token.
 * Forms keep their input across that trip, so nobody has to be warned.
 */
export function leavesToAddToken(event: MouseEvent): boolean {
  return (
    isAuthRequired() &&
    event.button === 0 &&
    !(event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) &&
    event.target instanceof Element &&
    event.target.closest("a[href='/settings']") !== null
  );
}

/** The values kept for this form, if the user left it to add a token. */
export function useKeptDraft<T>(key: string): T | undefined {
  const [kept] = useState(() => drafts.get(key) as T | undefined);
  return kept;
}

/** Keep `values` when the user leaves this form to add a token. */
export function useKeepDraft(key: string, values: unknown, dirty = true) {
  const latest = useRef(values);
  latest.current = dirty ? values : undefined;

  useEffect(() => {
    drafts.delete(key);
    const onClick = (event: MouseEvent) => {
      if (latest.current !== undefined && leavesToAddToken(event)) {
        drafts.set(key, latest.current);
      }
    };
    document.addEventListener("click", onClick, true);
    return () => document.removeEventListener("click", onClick, true);
  }, [key]);
}
