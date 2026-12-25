import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";

import { CommandPalette } from "@/components/layout/CommandPalette";

function renderPalette() {
  render(
    <MemoryRouter>
      <CommandPalette open onOpenChange={() => {}} />
    </MemoryRouter>,
  );
  return screen.getByRole("combobox", { name: "Search destinations" });
}

afterEach(() => {
  Reflect.deleteProperty(Element.prototype, "scrollIntoView");
});

it("scrolls the option chosen with the arrow keys into view", async () => {
  const scrolled: Array<string | null> = [];
  // jsdom has no layout and no scrollIntoView.
  Element.prototype.scrollIntoView = vi.fn(function (this: Element) {
    scrolled.push(this.textContent);
  });
  const user = userEvent.setup();
  await user.click(renderPalette());

  await user.keyboard("{ArrowUp}");

  expect(screen.getByRole("option", { selected: true })).toHaveTextContent(
    "Settings",
  );
  expect(scrolled[scrolled.length - 1]).toContain("Settings");
});

it("announces an empty result outside the listbox", async () => {
  const user = userEvent.setup();
  const input = renderPalette();

  await user.type(input, "zzzz");

  expect(screen.getByRole("status")).toHaveTextContent("No matches for “zzzz”.");
  expect(screen.getByRole("listbox")).toBeEmptyDOMElement();
  expect(input).toHaveAttribute("aria-expanded", "false");
});
