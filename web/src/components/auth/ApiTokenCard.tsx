import { KeyRound } from "lucide-react";
import { useState, type FormEvent } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";

import {
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Input,
  useToast,
} from "@/components/ui";
import {
  clearApiToken,
  getApiToken,
  isApiTokenRemembered,
  markAuthRequired,
  saveApiToken,
} from "@/lib/api-token";
import { api, normalizeError } from "@/lib/api";
import { queryKeys } from "@/lib/queries";

/**
 * Settings card for the webadmin API token. The value is never shown back:
 * the card only reports whether one is configured, where it is stored, and
 * whether the API currently accepts it.
 */
export function ApiTokenCard() {
  const queryClient = useQueryClient();
  const { toast } = useToast();
  const [configured, setConfigured] = useState(() => getApiToken() !== null);
  const [remembered, setRemembered] = useState(() => isApiTokenRemembered());
  const [token, setToken] = useState("");
  const [remember, setRemember] = useState(remembered);

  // Submissions check the token; /api/health answers without one.
  const check = useQuery({
    queryKey: queryKeys.submissions({ limit: 1 }),
    queryFn: ({ signal }) => api.submissions.list({ limit: 1 }, signal),
    enabled: configured,
    retry: false,
  });

  const connected = configured && check.isSuccess;
  const status = !configured
    ? { tone: "neutral" as const, label: "Not configured" }
    : connected
      ? { tone: "success" as const, label: "Connected" }
      : check.error
        ? { tone: "warning" as const, label: "Not accepted" }
        : { tone: "info" as const, label: "Checking…" };

  const refresh = () => {
    markAuthRequired(false);
    void queryClient.invalidateQueries();
  };

  const save = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const value = token.trim();
    if (!value) return;
    saveApiToken(value, { remember });
    setConfigured(true);
    setRemembered(remember);
    setToken("");
    refresh();
    toast({
      variant: "success",
      title: "API token saved",
      description: remember
        ? "Remembered on this device."
        : "Kept for this tab only.",
    });
  };

  const clear = () => {
    clearApiToken();
    setConfigured(false);
    setRemembered(false);
    setRemember(false);
    setToken("");
    refresh();
    toast({ title: "API token cleared" });
  };

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>API access</CardTitle>
          <CardDescription>
            Needed for every change, and to see submissions, when the server
            sets TASKFLOW_WEBADMIN_API_TOKEN.
          </CardDescription>
        </div>
        <KeyRound aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        <div className="flex flex-wrap items-center gap-2">
          <Badge dot tone={status.tone}>
            {status.label}
          </Badge>
          {configured && (
            <span className="text-xs text-muted">
              stored {remembered ? "on this device" : "for this tab"}
            </span>
          )}
        </div>

        {configured && check.error && (
          <p className="rounded-md border border-warning/30 bg-warning-soft px-3 py-2 text-xs text-warning">
            {normalizeError(check.error).message}
          </p>
        )}

        <form onSubmit={save} className="flex flex-col gap-3">
          <Input
            label="API token"
            type="password"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            autoComplete="off"
            spellCheck={false}
            placeholder="Paste the webadmin token"
            hint="Sent as Authorization: Bearer. It is never logged or shown again."
          />

          <label className="flex items-start gap-2 text-sm text-ink">
            <input
              type="checkbox"
              checked={remember}
              onChange={(event) => setRemember(event.target.checked)}
              className="mt-0.5 size-4 accent-accent"
            />
            <span className="flex flex-col gap-0.5">
              Remember on this device
              <span className="text-xs text-muted">
                Off by default: the token lasts for this tab. Remembering keeps
                it in localStorage after the browser closes - anyone using this
                browser could then use it.
              </span>
            </span>
          </label>

          <div className="flex flex-wrap items-center gap-2">
            <Button type="submit" size="sm" disabled={!token.trim()}>
              Save token
            </Button>
            <Button
              type="button"
              variant="secondary"
              size="sm"
              onClick={clear}
              disabled={!configured}
            >
              Clear token
            </Button>
          </div>
        </form>
      </CardContent>
    </Card>
  );
}
