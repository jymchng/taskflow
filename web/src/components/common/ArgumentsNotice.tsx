import { AlertTriangle } from "lucide-react";
import { useId, type ReactNode } from "react";
import { Link } from "react-router-dom";

export interface ArgumentsNoticeProps {
  /** `arguments_error` from the API; nothing is rendered without it. */
  reason: string | null | undefined;
  record: "run" | "schedule" | "submission";
  id: string;
  status?: string;
}

const linkStyles =
  "rounded-sm font-medium text-accent underline-offset-4 hover:underline";

/**
 * Says why stored task arguments can't be read and what to do about it. The API
 * reports what its own process can read, which can differ from the workers, so
 * the notice doesn't claim that the task failed because of it.
 */
export function ArgumentsNotice({
  reason,
  record,
  id,
  status,
}: ArgumentsNoticeProps) {
  const titleId = useId();
  if (!reason) return null;

  const Heading = record === "submission" ? "h3" : "h2";

  return (
    <section
      aria-labelledby={titleId}
      className="flex items-start gap-3 rounded-lg border border-warning/40 bg-warning-soft px-4 py-3"
    >
      <AlertTriangle
        aria-hidden="true"
        className="mt-0.5 size-4 shrink-0 text-warning"
      />
      <div className="flex min-w-0 flex-1 flex-col gap-1">
        <Heading id={titleId} className="text-sm font-medium text-ink">
          The console can&apos;t read the task arguments
        </Heading>
        <p className="break-words font-mono text-xs text-ink">{reason}</p>
        <p className="text-sm text-muted">{advice(record, id, status)}</p>
      </div>
    </section>
  );
}

function advice(
  record: ArgumentsNoticeProps["record"],
  id: string,
  status: string | undefined,
): ReactNode {
  if (status === "succeeded") {
    return `This ${record} succeeded, so the worker could read them. There is nothing to fix.`;
  }
  if (record === "schedule") {
    return (
      <>
        Runs fail on workers that can&apos;t read them either. Make the class
        importable where tasks run, or{" "}
        <Link to="/schedules/new" className={linkStyles}>
          create a new schedule
        </Link>{" "}
        with other arguments and delete this one.
      </>
    );
  }
  const submitAgain =
    record === "run" ? (
      <Link to="/submissions" className={linkStyles}>
        submit the task again
      </Link>
    ) : (
      "submit the task again"
    );
  // The CLI retries only these two states.
  const retryable = status === "failed" || status === "timed_out";
  return (
    <>
      Workers that can&apos;t read them either fail the task. Make the class
      importable where tasks run
      {retryable && (
        <>
          {" "}
          and run{" "}
          <code className="break-all font-mono text-xs text-ink">
            taskflow task retry {id}
          </code>
        </>
      )}
      , or {submitAgain} with other arguments.
    </>
  );
}
