# 0027. Point-and-click filters

- Status: accepted
- Date: 2026-12-01

## Context
Rows could be filtered by typing the filter grammar (`amount > 100 AND city IN (Baku, Ganja)`) or with "Filter to this value" on one cell. People who don't know the grammar couldn't pick several values of a column, give a range, ask for "the last 30 days" or "starts with". Once a filter ran, they couldn't take one part of it away without editing the text. The filter box didn't suggest column names. A profile listed a column's most frequent values, but they couldn't be clicked.

## Decision
- **A "Filter…" item in a column's menu** opens a dialog for that column (comparable types only). It has two parts.
  - **Values:**
    - **The list:** every value of the column, with its rows, most rows first, counted by one `GROUP BY` through the query engine (`column_filter::count_values_plan`). Only the rows the *other* columns' tests let through are counted, as a spreadsheet's filter does. The list holds up to the group budget (10,000 values); past that, the dialog says the column has too many values to list, and the condition still works.
    - **Ticking:** each value has a box; a search box narrows the list, and All / None set every box. Empty cells are listed as "(empty)".
    - **The test written:** the ticked values become `col IN (…)` or `col NOT IN (…)`, whichever names fewer values. `!=` never passes an empty cell, so when "(empty)" stays ticked, `OR col IS NULL` is added.
    - **Limit:** a filter names at most 56 values (`MAX_CHOSEN_VALUES`), leaving room in the 64-test limit for other tests.
  - **Condition, by type:**
    - **Numbers:** from and to, either optional.
    - **Dates and timestamps:**
      - presets (Today, Last 7 days, Last 30 days, This month, This year) counted back from today on this computer's clock;
      - or from and to. On a timestamp, "to" a day means before the next midnight.
    - **Text:** contains, starts with, ends with or is.
- **The dialog writes filter-box text.**
  - **What gets applied:** the tests it makes on its column, joined with `AND` to the filter's tests on other columns, which run as any typed filter does. The text appears in the filter box.
  - **Reopening:** the dialog reads back the tests on its column that it can show (ticked values, ranges, text tests). Others are named as "Replaces: …" and replaced.
  - **"Clear this column"** keeps the other columns' tests.
- **Chips:** while a filter is applied, a row of chips above the grid shows its parts, one per top-level `AND` part.
  - A chip's × takes that part out.
  - Clicking a chip whose tests are on one column opens that column's dialog.
  - "Clear all" shows every row.
  - Filtered columns get a funnel next to their name in the header.
- **New grammar:** `starts with` and `ends with` join `contains` in the filter grammar. They match case as `contains` does, and read the same row groups (statistics never rule a group out for them).
- **The filter box suggests column names** for the word being typed: names starting with it, then names containing it. Tab or a click takes one. While names are offered, Tab doesn't move focus.
- **Profile values:** clicking one of a profile's most frequent values adds `column == value` to the filter.

## Consequences
- Choosing values, a range, a recent period or a text test takes no grammar. The filter stays plain text that can be read, edited, copied and restored with the session.
- Listing values costs one aggregate query over the rows the other tests let through, bounded by the group budget and cancelled when the dialog closes.
- Text tests match case, as `contains` always has. A case-insensitive test is a separate decision, because it would change `contains`.
