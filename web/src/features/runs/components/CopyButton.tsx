import { Check, Copy } from "lucide-react";
import { useEffect, useRef, useState } from "react";

import { Button, useToast } from "@/components/ui";
import { copyText } from "@/features/runs/lib/clipboard";

export interface CopyButtonProps {
  value: string;
  /** What is being copied, e.g. "Run ID" - used in the label and toast. */
  label: string;
  /** Render only the icon (the accessible name stays). */
  iconOnly?: boolean;
  className?: string;
}

/** Copy-to-clipboard action with a short success state and a toast fallback. */
export function CopyButton({
  value,
  label,
  iconOnly = true,
  className,
}: CopyButtonProps) {
  const { toast } = useToast();
  const [copied, setCopied] = useState(false);
  const timer = useRef<number>();

  useEffect(() => () => window.clearTimeout(timer.current), []);

  const onCopy = async () => {
    const ok = await copyText(value);
    if (!ok) {
      toast({
        title: `Couldn't copy ${label.toLowerCase()}`,
        description: "Clipboard access was blocked by the browser.",
        variant: "error",
      });
      return;
    }
    setCopied(true);
    window.clearTimeout(timer.current);
    timer.current = window.setTimeout(() => setCopied(false), 1_500);
    toast({
      title: `${label} copied`,
      description:
        value.length > 80 ? `${value.slice(0, 77)}…` : value,
      variant: "success",
      duration: 2_500,
    });
  };

  return (
    <Button
      variant="ghost"
      size="sm"
      onClick={() => void onCopy()}
      aria-label={`Copy ${label.toLowerCase()}`}
      className={className}
    >
      {copied ? (
        <Check aria-hidden="true" className="size-3.5 text-success" />
      ) : (
        <Copy aria-hidden="true" className="size-3.5" />
      )}
      {copied ? "Copied" : iconOnly ? null : "Copy"}
    </Button>
  );
}
