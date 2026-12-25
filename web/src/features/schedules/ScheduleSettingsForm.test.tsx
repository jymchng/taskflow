import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { expect, it, vi } from "vitest";

import { ToastProvider } from "@/components/ui";
import { ScheduleSettingsForm } from "@/features/schedules/ScheduleSettingsForm";
import {
  defaultDraft,
  draftFromTrigger,
  draftToTrigger,
} from "@/features/schedules/trigger";
import type { Schedule, Trigger } from "@/types/api";

function intervalSchedule(fixedRate: boolean): Schedule {
  return {
    id: "sch_1",
    task_name: "reports.sync",
    trigger: { kind: "interval", seconds: 300, fixed_rate: fixedRate },
    enabled: true,
    status: "active",
    queue: "default",
  };
}

/** Open the editor and return a save() that resolves to the PATCHed trigger. */
async function openEditor(schedule: Schedule) {
  const fetchMock = vi.fn(async (_input: unknown, init?: RequestInit) => {
    const patch = JSON.parse(String(init?.body)) as Partial<Schedule>;
    return new Response(JSON.stringify({ ...schedule, ...patch }), {
      status: 200,
    });
  });
  vi.stubGlobal("fetch", fetchMock);

  render(
    <QueryClientProvider client={new QueryClient()}>
      <ToastProvider>
        <ScheduleSettingsForm schedule={schedule} />
      </ToastProvider>
    </QueryClientProvider>,
  );
  const user = userEvent.setup();
  await user.click(screen.getByRole("button", { name: "Edit" }));

  const save = async (): Promise<Trigger> => {
    await user.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1));
    const init = fetchMock.mock.calls[0]?.[1];
    return (JSON.parse(String(init?.body)) as { trigger: Trigger }).trigger;
  };
  return { user, save };
}

it.each([false, true])(
  "keeps fixed_rate=%s when the interval amount changes",
  async (fixedRate) => {
    const { user, save } = await openEditor(intervalSchedule(fixedRate));
    const amount = screen.getByLabelText("Every");
    await user.clear(amount);
    await user.type(amount, "10");
    expect(await save()).toEqual({
      kind: "interval",
      seconds: 600,
      fixed_rate: fixedRate,
    });
  },
);

it("keeps fixed delay when the unit changes", async () => {
  const { user, save } = await openEditor(intervalSchedule(false));
  await user.selectOptions(screen.getByLabelText("Unit"), "hours");
  expect(await save()).toEqual({
    kind: "interval",
    seconds: 18000,
    fixed_rate: false,
  });
});

it("keeps fixed delay through a kind round trip and a preset", async () => {
  const { user, save } = await openEditor(intervalSchedule(false));
  await user.click(screen.getByRole("radio", { name: /Cron/ }));
  await user.click(screen.getByRole("radio", { name: /Interval/ }));
  await user.click(screen.getByRole("button", { name: "15 min" }));
  expect(await save()).toEqual({
    kind: "interval",
    seconds: 900,
    fixed_rate: false,
  });
});

it.each([45, 300, 7200])("round-trips a %s second fixed delay", (seconds) => {
  const trigger: Trigger = { kind: "interval", seconds, fixed_rate: false };
  expect(draftToTrigger(draftFromTrigger(trigger)).trigger).toEqual(trigger);
});

it("leaves the mode to the API default for a new interval", () => {
  expect(draftToTrigger(defaultDraft("interval")).trigger).toEqual({
    kind: "interval",
    seconds: 300,
  });
});

it("keeps keyboard focus in the card when editing starts and ends", async () => {
  const { user } = await openEditor(intervalSchedule(true));
  expect(screen.getByRole("radio", { name: /Interval/ })).toHaveFocus();

  await user.click(screen.getByRole("button", { name: "Cancel" }));
  expect(screen.getByRole("button", { name: "Edit" })).toHaveFocus();

  await user.click(screen.getByRole("button", { name: "Edit" }));
  await user.type(screen.getByLabelText("Description"), "nightly");
  await user.click(screen.getByRole("button", { name: "Save changes" }));
  await waitFor(() =>
    expect(screen.getByRole("button", { name: "Edit" })).toHaveFocus(),
  );
});
