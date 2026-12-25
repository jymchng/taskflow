import { readFileSync } from "node:fs";

import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";

import { App } from "@/App";
import {
  apiError,
  jsonResponse,
  renderWithProviders,
} from "@/features/submissions/test-utils";
import { markAuthRequired } from "@/lib/api-token";
import { ThemeProvider } from "@/providers/theme";

/** A refused form, as web/docs/focus.md describes it. */

const schedule = {
  id: "sch_1",
  task_name: "reports.sync",
  trigger: { kind: "interval", seconds: 300, fixed_rate: true },
  enabled: true,
  status: "active",
  queue: "default",
  description: null,
};

beforeAll(async () => {
  await import("@/pages/ScheduleDetailPage");
  await import("@/pages/ScheduleNewPage");
  await import("@/pages/SubmissionsPage");
}, 30_000);

beforeEach(() => {
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const { pathname } = new URL(String(input), "http://localhost");
      if (init?.method) return apiError("authentication_required", "no", 401);
      if (pathname === "/api/schedules/sch_1") return jsonResponse(schedule);
      if (pathname === "/api/tasks") {
        return jsonResponse([{ name: "reports.sync", queue: "default" }]);
      }
      if (pathname === "/api/submissions") return jsonResponse([]);
      return jsonResponse({
        data: [],
        meta: { limit: 100, offset: 0, total: 0 },
      });
    }),
  );
});

afterEach(() => act(() => markAuthRequired(false)));

function open(route: string) {
  renderWithProviders(
    <ThemeProvider>
      <App />
    </ThemeProvider>,
    { route },
  );
  return userEvent.setup();
}

type User = ReturnType<typeof open>;

async function chooseTask(user: User) {
  // The submissions list has a task filter too; the form comes first.
  // By text: a role query is slow over the options of the timezone field.
  const [option] = await screen.findAllByText(
    /reports\.sync/,
    { selector: "option" },
    { timeout: 5_000 },
  );
  await user.selectOptions(option.closest("select")!, "reports.sync");
}

/** The error in the page: submitting also shows a toast with this title. */
const pageError = (title: string) =>
  screen
    .queryAllByText(title)
    .map((element) => element.closest<HTMLElement>("main [role=alert]"))
    .find(Boolean);

const forms = [
  {
    route: "/schedules/new",
    title: "Couldn't create the schedule",
    button: "Create schedule",
    field: "Description",
    prepare: chooseTask,
  },
  {
    route: "/schedules/sch_1",
    title: "Couldn't update the schedule",
    button: "Save changes",
    field: "Description",
    prepare: async (user: User) => {
      await user.click(await screen.findByRole("button", { name: "Edit" }));
      await user.type(screen.getByLabelText("Description"), "a");
    },
  },
  {
    route: "/submissions",
    title: "Couldn't submit the task",
    button: "Submit",
    field: "Queue",
    prepare: chooseTask,
  },
];

it.each(forms)(
  "focuses the error each time: $title",
  async ({ route, title, button, field, prepare }) => {
    const user = open(route);
    await prepare(user);

    const expectErrorFocus = () =>
      waitFor(() => expect(pageError(title)).toHaveFocus());
    await user.click(screen.getByRole("button", { name: button }));
    await expectErrorFocus();

    // Typing goes on undisturbed, and the same refusal moves focus again.
    await user.type(screen.getByLabelText(field), "xy");
    expect(screen.getByLabelText(field)).toHaveFocus();
    await user.click(screen.getByRole("button", { name: button }));
    await expectErrorFocus();
  },
  20_000,
);

/** WCAG contrast of two `--color-*` tokens, given as "r g b". */
function contrast(a: string, b: string): number {
  const [light, dark] = [a, b]
    .map((color) => {
      const [r, g, bl] = color.split(" ").map((part) => {
        const value = Number(part) / 255;
        return value <= 0.04045
          ? value / 12.92
          : ((value + 0.055) / 1.055) ** 2.4;
      });
      return 0.2126 * r + 0.7152 * g + 0.0722 * bl;
    })
    .sort((x, y) => y - x);
  return (light + 0.05) / (dark + 0.05);
}

it("shows a readable link to Settings in both themes", async () => {
  const user = open("/schedules/new");
  await chooseTask(user);
  await user.click(screen.getByRole("button", { name: "Create schedule" }));
  await screen.findByText("Couldn't create the schedule");
  const link = within(pageError("Couldn't create the schedule")!).getByRole(
    "link",
    { name: "Open Settings" },
  );
  const color = /(?:^| )text-(accent|danger|ink)(?: |$)/.exec(link.className)![1];

  const css = readFileSync("src/styles/tokens.css", "utf8");
  const values = (token: string) =>
    [...css.matchAll(new RegExp(`--color-${token}: ([\\d ]+);`, "g"))].map(
      (match) => match[1],
    );
  const texts = values(color);
  const backgrounds = values("danger-soft");
  expect(texts).toHaveLength(2);
  texts.forEach((text, theme) =>
    expect(contrast(text, backgrounds[theme])).toBeGreaterThanOrEqual(4.5),
  );
});
