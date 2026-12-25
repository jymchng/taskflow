import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useLocation } from "react-router-dom";
import { expect, it, vi } from "vitest";

import { RunsHistory } from "@/features/runs";
import {
  jsonResponse,
  renderWithProviders,
} from "@/features/submissions/test-utils";

function CurrentSearch() {
  return <output aria-label="URL search">{useLocation().search}</output>;
}

function openRuns(route: string) {
  const runs = ["daily report", "dailyreport"].map((task_name, index) => ({
    id: `inv_${index}`,
    task_name,
    status: "succeeded",
  }));
  vi.stubGlobal(
    "fetch",
    vi.fn(async () =>
      jsonResponse({ data: runs, meta: { limit: 100, offset: 0, total: 2 } }),
    ),
  );
  renderWithProviders(
    <>
      <RunsHistory />
      <CurrentSearch />
    </>,
    { route },
  );
}

it("keeps spaces while typing a search", async () => {
  openRuns("/runs");
  await screen.findByRole("link", { name: /^dailyreport/ });
  const search = screen.getByLabelText("Search");
  await userEvent.type(search, "daily rep");

  expect(search).toHaveValue("daily rep");
  expect(screen.getByLabelText("URL search")).toHaveTextContent("?q=daily+rep");
  expect(screen.getByRole("link", { name: /^daily report/ })).toBeVisible();
  expect(screen.queryByRole("link", { name: /^dailyreport/ })).toBeNull();
});

it("drops a search that is only spaces from the URL", async () => {
  openRuns("/runs?q=x");
  const search = await screen.findByLabelText("Search");
  await userEvent.clear(search);
  await userEvent.type(search, "  ");
  expect(screen.getByLabelText("URL search")).toBeEmptyDOMElement();
});
