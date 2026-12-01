# 0031. Steps, undo and saved views

- Status: accepted
- Date: 2026-12-01

## Context
The grid's view is built up from filters, sorts and column changes: hidden, moved and pinned columns, and number formats. Nothing could be undone, so a wrong click meant rebuilding the view by hand. There was no list of what had been applied, and no way to keep a view and come back to it later or on another file. Spreadsheet and BI users expect Ctrl+Z and a list of applied steps.

## Decision
- **A view, by column name:** `session::GridView` holds the filter text, the sort keys, the column order (empty for the file's own order), the hidden columns, the pinned count and the number formats.
  - Column widths are left out, so dragging a column's edge is not a step.
  - Very wide files (more than `MAX_LAYOUT_COLUMNS` columns) keep no order, as their layouts aren't saved either.
  - A SQL result is not a view. The query stays in the editor and the SQL history.
- **Undo history, one per tab:** `view::ViewHistory` keeps up to 50 views to go back to, plus those undone.
  - **When it looks:** only when the grid's generation or the column layout's revision changes. `ColumnLayout::revision` counts every change except widths. So the view is worked out only after something happened, not every frame.
  - **What counts as a step:** a view different from the last one. A new step drops what was undone.
  - **Not kept:** the history lives with the tab and is not saved in the session. Opening another file in the tab starts a new one.
- **Undo and redo:** Ctrl+Z, and Ctrl+Y or Ctrl+Shift+Z, while no text box has focus (a text box keeps its own undo). Also Undo and Redo buttons in the Steps menu, whose tooltips say what they would undo, e.g. "Undo the sort".
  - **How a view is applied:** columns at once. The filter and sort are read again only when they differ from what is shown. Undoing a column change reads nothing.
  - **From a SQL result:** Undo goes back to the grid's view first.
- **Steps:** a Steps menu in the top bar lists what the view applies, in the order it acts. Each step has a × that takes it away:
  - each part of the filter's top-level `AND`;
  - the sort;
  - hidden columns;
  - moved columns;
  - pinned columns;
  - number formats.

  "Remove all steps" goes back to the plain file. Taking a step away is itself a step, so it can be undone.
- **Saved views:** the Steps menu saves the view under a name (the same name replaces it) and lists saved views. Applying one is a step; deleting one asks first.
  - **Status:** when applying a view starts a scan, the result remembers the view's name (`FilteredGrid::view`), so the scan's messages read `View "Long delays" · Filter result: 48,985 rows` rather than replacing the view's name.
  - **Where they're kept:** in the session (`saved_views`, at most 50). Names are at most 80 characters, filters at most 16 KB, and order and hidden lists at most `MAX_LAYOUT_COLUMNS` names.
  - **Other files:** views are kept by column name, so one applies to any file. Columns the file lacks are passed over, and the status bar says how many.

## Consequences
- Every filter, sort and column change can be taken back, one at a time or as a step from the list, without rebuilding the view.
- The steps list describes what is applied, not the order things were done in. Taking out a step from the middle never has to replay the ones after it, which would mean rescanning the file several times. The undo history covers the order of changes.
- A tab's history holds at most 50 views, each its filter text and the column names it changes. Undoing a filter or sort reads the file again, like applying it did.
- The session file gains `saved_views`. Older session files read without it (`serde(default)`), so `SESSION_VERSION` stays 1.
