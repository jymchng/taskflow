import {
  Copy,
  Database,
  ExternalLink,
  Monitor,
  Moon,
  Server,
  Sun,
  type LucideIcon,
} from "lucide-react";
import type { ReactNode } from "react";

import { ApiTokenCard } from "@/components/auth/ApiTokenCard";
import { ErrorState } from "@/components/common/ErrorState";
import { PageHeader } from "@/components/layout/PageHeader";
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Skeleton,
  useToast,
} from "@/components/ui";
import { API_BASE_URL, normalizeError } from "@/lib/api";
import { useHealth } from "@/lib/queries";
import { toneForStatus } from "@/lib/status";
import { useTheme, type ThemePreference } from "@/providers/theme";

const THEME_OPTIONS: Array<{
  value: ThemePreference;
  label: string;
  description: string;
  icon: LucideIcon;
}> = [
  {
    value: "light",
    label: "Light",
    description: "Paper surfaces, dark ink.",
    icon: Sun,
  },
  {
    value: "dark",
    label: "Dark",
    description: "Low-light console.",
    icon: Moon,
  },
  {
    value: "system",
    label: "System",
    description: "Follow the OS setting.",
    icon: Monitor,
  },
];

function InfoRow({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 border-b border-line/70 py-2.5 last:border-b-0">
      <dt className="text-sm text-muted">{label}</dt>
      <dd className="flex min-w-0 items-center gap-2 text-right text-sm text-ink">
        {children}
      </dd>
    </div>
  );
}

function ConnectionCard() {
  const { data, error, isLoading, refetch, isFetching } = useHealth();
  const { toast } = useToast();
  const absoluteUrl = new URL(API_BASE_URL, window.location.origin).toString();

  const copyUrl = async () => {
    try {
      await navigator.clipboard.writeText(absoluteUrl);
      toast({ title: "API URL copied", description: absoluteUrl });
    } catch {
      toast({
        variant: "error",
        title: "Couldn't copy the URL",
        description: "Clipboard access was blocked by the browser.",
      });
    }
  };

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Backend connection</CardTitle>
          <CardDescription>Live facts from /api/health.</CardDescription>
        </div>
        <Server aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent>
        {isLoading ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-7 w-full" />
            <Skeleton className="h-7 w-full" />
            <Skeleton className="h-7 w-2/3" />
          </div>
        ) : error ? (
          <ErrorState
            compact
            error={normalizeError(error)}
            onRetry={() => void refetch()}
          />
        ) : data ? (
          <>
            <dl className="flex flex-col">
              <InfoRow label="Status">
                <Badge dot tone={toneForStatus(data.status)}>
                  {data.status}
                </Badge>
              </InfoRow>
              <InfoRow label="Scheduler">
                <Badge tone={data.scheduler_running ? "success" : "warning"}>
                  {data.scheduler_running ? "Running" : "Stopped"}
                </Badge>
              </InfoRow>
              <InfoRow label="API version">
                <span className="font-mono text-xs">{data.version}</span>
              </InfoRow>
              <InfoRow label="Database">
                <span className="min-w-0 break-all font-mono text-xs">{data.database}</span>
              </InfoRow>
              <InfoRow label="API base URL">
                <code className="truncate rounded bg-surface-2 px-1.5 py-0.5 font-mono text-xs">
                  {API_BASE_URL}
                </code>
                <Button
                  variant="ghost"
                  size="icon"
                  onClick={() => void copyUrl()}
                  aria-label="Copy API base URL"
                  title="Copy API base URL"
                  className="size-7"
                >
                  <Copy aria-hidden="true" className="size-3.5" />
                </Button>
              </InfoRow>
            </dl>
            <div className="mt-3 flex items-center gap-2">
              <Button
                variant="secondary"
                size="sm"
                onClick={() => void refetch()}
                disabled={isFetching}
              >
                Re-check connection
              </Button>
              <a
                href={`${API_BASE_URL}/health`}
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1 rounded-sm text-sm text-accent transition-colors hover:text-accent-strong"
              >
                Raw health
                <ExternalLink aria-hidden="true" className="size-3" />
              </a>
            </div>
          </>
        ) : null}
      </CardContent>
    </Card>
  );
}

function AppearanceCard() {
  const { preference, resolved, setPreference } = useTheme();

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Appearance</CardTitle>
          <CardDescription>
            Saved in this browser; currently showing {resolved}.
          </CardDescription>
        </div>
        <Sun aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent>
        <fieldset>
          <legend className="sr-only">Theme preference</legend>
          <div className="grid gap-2 sm:grid-cols-3">
            {THEME_OPTIONS.map((option) => {
              const Icon = option.icon;
              return (
                <label
                  key={option.value}
                  className="group relative flex cursor-pointer flex-col gap-1 rounded-lg border border-line bg-surface p-3 transition-colors has-[:checked]:border-accent has-[:checked]:bg-accent-soft has-[:focus-visible]:outline has-[:focus-visible]:outline-2 has-[:focus-visible]:outline-offset-2 has-[:focus-visible]:outline-focus hover:border-line-strong"
                >
                  <input
                    type="radio"
                    name="theme-preference"
                    value={option.value}
                    checked={preference === option.value}
                    onChange={() => setPreference(option.value)}
                    className="sr-only"
                  />
                  <span className="flex items-center gap-1.5 text-sm font-medium text-ink">
                    <Icon aria-hidden="true" className="size-4" />
                    {option.label}
                  </span>
                  <span className="text-xs text-muted">{option.description}</span>
                </label>
              );
            })}
          </div>
        </fieldset>
        <p className="mt-3 text-xs text-muted">
          Stored as <code className="font-mono">taskflow-theme</code> in
          localStorage and applied before first paint.
        </p>
      </CardContent>
    </Card>
  );
}

function DataCard() {
  const { data } = useHealth();

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Data</CardTitle>
          <CardDescription>Where state lives.</CardDescription>
        </div>
        <Database aria-hidden="true" className="mt-0.5 size-4 text-subtle" />
      </CardHeader>
      <CardContent>
        <dl className="flex flex-col">
          <InfoRow label="Database">
            <span className="truncate font-mono text-xs">
              {data?.database ?? "Unknown"}
            </span>
          </InfoRow>
          <InfoRow label="Console storage">
            <span className="text-xs">Theme preference and API token</span>
          </InfoRow>
        </dl>
        <p className="mt-3 text-xs text-muted">
          The console keeps no task or schedule data in the browser; everything
          is read from the API. The API token stays in sessionStorage unless you
          opt into remembering it on this device.
        </p>
      </CardContent>
    </Card>
  );
}

const DOC_LINKS = [
  {
    label: "Taskflow documentation",
    href: "https://github.com/jymchng/taskflow/tree/main/docs",
  },
  {
    label: "API overview",
    href: "https://github.com/jymchng/taskflow/blob/main/docs/api/index.md",
  },
  {
    label: "CLI reference",
    href: "https://github.com/jymchng/taskflow/blob/main/docs/cli.md",
  },
  {
    label: "Deployment guides",
    href: "https://github.com/jymchng/taskflow/tree/main/docs/deployment",
  },
];

function DocsCard() {
  return (
    <Card>
      <CardHeader>
        <div className="flex flex-col gap-0.5">
          <CardTitle>Documentation</CardTitle>
          <CardDescription>Taskflow reference material.</CardDescription>
        </div>
      </CardHeader>
      <CardContent className="px-0 pb-1 pt-2">
        <ul className="divide-y divide-line">
          {DOC_LINKS.map((link) => (
            <li key={link.href}>
              <a
                href={link.href}
                target="_blank"
                rel="noreferrer"
                className="flex items-center justify-between gap-3 px-4 py-2.5 text-sm text-ink transition-colors hover:bg-surface-2/60 hover:text-accent"
              >
                {link.label}
                <ExternalLink
                  aria-hidden="true"
                  className="size-3.5 shrink-0 text-subtle"
                />
              </a>
            </li>
          ))}
        </ul>
      </CardContent>
    </Card>
  );
}

export function SettingsPage() {
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title="Settings"
        description="Connection details, appearance and where the console keeps its data."
      />
      <div className="grid gap-5 lg:grid-cols-[minmax(0,1.1fr)_minmax(0,0.9fr)] lg:items-start">
        <div className="flex min-w-0 flex-col gap-5">
          <ConnectionCard />
          <ApiTokenCard />
          <DataCard />
        </div>
        <div className="flex min-w-0 flex-col gap-5">
          <AppearanceCard />
          <DocsCard />
        </div>
      </div>
    </div>
  );
}
