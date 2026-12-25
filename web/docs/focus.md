# Keyboard focus

One rule covers the whole console: **focus never falls back to the page body.**
When the control that had it is gone, focus goes to what replaced it:

1. **After a navigation**, to the new page's `h1`. This covers links, the
   command palette, Back and Forward, and creating or deleting a schedule. A
   screen reader announces the page, and Tab continues from its top. The first
   page load leaves focus to the browser.
2. **When a dialog or the mobile menu closes**, back to the control that opened
   it.
3. **When that control, or any focused element, is removed from the page**, to
   the page's `h1`: for example the row of a deleted schedule.
4. **When the API refuses a form**, to the error above its fields. The button
   can be a full screen below it, so this also scrolls the error into view. It
   happens again for each refusal, even if the text is the same. Fields that
   the console itself finds invalid come first: the first one gets focus.

A page that loads slowly takes focus when its heading appears, unless the user
has already focused something else.

## For contributors

- `PageHeader` renders the `h1` and applies rule 1. A page needs nothing else;
  a page without a `PageHeader` breaks the rule.
- `Dialog` applies rule 2, and `AppShell` watches `<main>` for rule 3
  (`src/lib/page-focus.ts`).
- Prefer `aria-disabled` to `disabled` for a control that its own action turns
  off, like Cancel on a submission row. A disabled control can't take focus
  back, so the user would lose their place in the list.
- `ErrorState` applies rule 4 with `takeFocus`. It focuses when it is mounted,
  so clear the error before each request, or give it a `key` per request. Do not
  use `takeFocus` for an error that no user action caused, such as a list that
  failed to load.
- A form that swaps its controls moves focus itself, in a layout effect, as the
  schedule editor does between Edit, Save and Cancel.
