import { AlertTriangle } from "lucide-react";

import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui";
import { CopyButton } from "@/features/runs/components/CopyButton";
import {
  looksLikeTraceback,
  runErrorText,
} from "@/features/runs/lib/status";
import { cn } from "@/lib/cn";
import type { Run } from "@/types/api";

export interface RunErrorCardProps {
  error: Run["error"];
}

/**
 * The API's last error string. When taskflow attached a traceback it is shown
 * whole, wrapped and scrollable, with a copy action for bug reports.
 */
export function RunErrorCard({ error }: RunErrorCardProps) {
  const text = runErrorText(error);
  if (!text) return null;

  const traceback = looksLikeTraceback(text);
  const firstLine = text.split("\n")[0];

  return (
    <Card className="border-danger/30">
      <CardHeader className="flex-wrap items-start gap-2">
        <div className="flex min-w-0 flex-col gap-0.5">
          <CardTitle className="flex items-center gap-1.5 text-danger">
            <AlertTriangle aria-hidden="true" className="size-4 shrink-0" />
            {traceback ? "Traceback" : "Error"}
          </CardTitle>
          <CardDescription className="break-words">
            {traceback
              ? "The last execution failed with this traceback."
              : firstLine}
          </CardDescription>
        </div>
        <CopyButton value={text} label="Error" iconOnly={false} />
      </CardHeader>
      <CardContent>
        <pre
          tabIndex={0}
          role="region"
          aria-label="Run error details"
          className={cn(
            "max-h-96 overflow-auto rounded-md bg-surface-2 p-3 font-mono text-xs leading-relaxed text-ink",
            traceback
              ? "whitespace-pre"
              : "whitespace-pre-wrap break-words",
          )}
        >
          {text}
        </pre>
      </CardContent>
    </Card>
  );
}
