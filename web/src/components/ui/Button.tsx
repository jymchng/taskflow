import { forwardRef, type ButtonHTMLAttributes } from "react";

import { cn } from "@/lib/cn";

export type ButtonVariant = "primary" | "secondary" | "ghost" | "danger" | "link";
export type ButtonSize = "sm" | "md" | "icon";

export interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant;
  size?: ButtonSize;
}

const VARIANTS: Record<ButtonVariant, string> = {
  primary:
    "border border-transparent bg-accent text-accent-ink hover:bg-accent-strong",
  secondary:
    "border border-line-strong bg-surface text-ink hover:border-muted/60 hover:bg-surface-2",
  ghost:
    "border border-transparent text-muted hover:bg-surface-2 hover:text-ink",
  danger:
    "border border-danger/30 bg-danger-soft text-danger hover:border-danger/50 hover:bg-danger/15",
  link: "h-auto border-0 bg-transparent p-0 text-accent underline underline-offset-4 hover:text-accent-strong",
};

const SIZES: Record<ButtonSize, string> = {
  sm: "h-8 gap-1.5 px-2.5 text-sm",
  md: "h-9 gap-2 px-3.5 text-base",
  icon: "size-9 p-0",
};

/** Shared button look for places that render a link instead of a button. */
export function buttonStyles({
  variant = "primary",
  size = "md",
  className,
}: {
  variant?: ButtonVariant;
  size?: ButtonSize;
  className?: string;
} = {}): string {
  return cn(
    "inline-flex shrink-0 items-center justify-center rounded-md font-medium transition-colors",
    "disabled:pointer-events-none disabled:opacity-50 aria-disabled:cursor-default aria-disabled:opacity-50",
    variant === "link" ? "" : SIZES[size],
    VARIANTS[variant],
    className,
  );
}

/** Base action button. Focus rings come from the global :focus-visible rule. */
export const Button = forwardRef<HTMLButtonElement, ButtonProps>(
  ({ className, variant = "primary", size = "md", type = "button", ...props }, ref) => (
    <button
      ref={ref}
      type={type}
      className={buttonStyles({ variant, size, className })}
      {...props}
    />
  ),
);
Button.displayName = "Button";
