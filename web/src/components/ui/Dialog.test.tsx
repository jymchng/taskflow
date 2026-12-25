import { act, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useReducer, useState, type ReactElement } from "react";
import { expect, it, vi } from "vitest";

import { Dialog } from "@/components/ui";
import { CancelSubmissionDialog } from "@/features/submissions/CancelSubmissionDialog";
import { SubmissionDetailDialog } from "@/features/submissions/SubmissionDetailDialog";
import {
  makeSubmission,
  renderWithProviders,
  stubApi,
} from "@/features/submissions/test-utils";

/** Let the dialog's opening animation frame move focus into the panel. */
async function nextFrame() {
  await act(
    () =>
      new Promise<void>((resolve) => {
        window.requestAnimationFrame(() => resolve());
      }),
  );
}

let rerenderHost: () => void = () => {};

/** Renders its child again on demand, as a poll or clock tick does. */
function Host({ children }: { children: () => ReactElement }) {
  const [, tick] = useReducer((count: number) => count + 1, 0);
  rerenderHost = tick;
  return children();
}

/** Re-render the host and report every element that received focus. */
async function focusMovesDuringRerender(): Promise<Element[]> {
  const moves: Element[] = [];
  const record = (event: FocusEvent) => moves.push(event.target as Element);
  document.addEventListener("focusin", record);
  act(() => rerenderHost());
  await nextFrame();
  document.removeEventListener("focusin", record);
  return moves;
}

function OpenableDialog() {
  const [open, setOpen] = useState(false);
  return (
    <>
      <button type="button" onClick={() => setOpen(true)}>
        Open
      </button>
      <Dialog
        open={open}
        onOpenChange={(next) => setOpen(next)}
        title="Details"
        footer={<button type="button">Last</button>}
      >
        <input aria-label="Name" />
      </Dialog>
    </>
  );
}

it("keeps focus in place when the parent passes a new onOpenChange", async () => {
  render(<Host>{() => <OpenableDialog />}</Host>);
  await userEvent.click(screen.getByRole("button", { name: "Open" }));
  await nextFrame();
  expect(screen.getByRole("dialog")).toHaveFocus();

  const input = screen.getByLabelText("Name");
  act(() => input.focus());
  expect(await focusMovesDuringRerender()).toEqual([]);
  expect(input).toHaveFocus();
});

it("keeps focus in the submission detail dialog across re-renders", async () => {
  const submission = makeSubmission({ status: "running" });
  stubApi({ submissions: [submission] });
  renderWithProviders(
    <Host>
      {() => (
        <SubmissionDetailDialog
          submissionId={submission.id}
          onOpenChange={() => {}}
          onRequestCancel={() => {}}
        />
      )}
    </Host>,
  );
  await screen.findByText(/^Live/);
  await nextFrame();

  const close = screen.getByRole("button", { name: "Close" });
  act(() => close.focus());
  expect(await focusMovesDuringRerender()).toEqual([]);
  expect(close).toHaveFocus();
});

it("keeps focus in the cancel confirmation across re-renders", async () => {
  const submission = makeSubmission();
  renderWithProviders(
    <Host>
      {() => (
        <CancelSubmissionDialog
          submission={submission}
          onOpenChange={() => {}}
        />
      )}
    </Host>,
  );
  await nextFrame();

  const keep = screen.getByRole("button", { name: "Keep it" });
  act(() => keep.focus());
  expect(await focusMovesDuringRerender()).toEqual([]);
  expect(keep).toHaveFocus();
});

it("calls the latest onOpenChange on Escape", async () => {
  const first = vi.fn();
  const latest = vi.fn();
  const { rerender } = render(
    <Dialog open onOpenChange={first} title="Details">
      Body
    </Dialog>,
  );
  rerender(
    <Dialog open onOpenChange={latest} title="Details">
      Body
    </Dialog>,
  );
  await userEvent.keyboard("{Escape}");
  expect(first).not.toHaveBeenCalled();
  expect(latest).toHaveBeenCalledExactlyOnceWith(false);
});

it("locks scroll while open, then restores it and the opener's focus", async () => {
  render(<OpenableDialog />);
  const opener = screen.getByRole("button", { name: "Open" });
  await userEvent.click(opener);
  await nextFrame();
  expect(document.body.style.overflow).toBe("hidden");

  await userEvent.keyboard("{Escape}");
  expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  expect(document.body.style.overflow).toBe("");
  expect(opener).toHaveFocus();
});

it("restores the opener's focus when unmounted while open", async () => {
  function Page({ showDialog }: { showDialog: boolean }) {
    return (
      <>
        <button type="button">Opener</button>
        {showDialog && (
          <Dialog open onOpenChange={() => {}} title="Details">
            Body
          </Dialog>
        )}
      </>
    );
  }
  const { rerender } = render(<Page showDialog={false} />);
  const opener = screen.getByRole("button", { name: "Opener" });
  act(() => opener.focus());
  rerender(<Page showDialog />);
  await nextFrame();
  expect(screen.getByRole("dialog")).toHaveFocus();

  rerender(<Page showDialog={false} />);
  expect(opener).toHaveFocus();
});

it("wraps Tab and Shift+Tab inside the dialog", async () => {
  render(<OpenableDialog />);
  const user = userEvent.setup();
  await user.click(screen.getByRole("button", { name: "Open" }));
  await nextFrame();

  const first = screen.getByRole("button", { name: "Close dialog" });
  const last = screen.getByRole("button", { name: "Last" });
  act(() => last.focus());
  await user.tab();
  expect(first).toHaveFocus();
  await user.tab({ shift: true });
  expect(last).toHaveFocus();
});
