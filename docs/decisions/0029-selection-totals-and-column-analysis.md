# 0029. Selection totals and one-click column analysis

- Status: accepted
- Date: 2026-12-01

## Context
Spreadsheet users select a few cells and read their sum and average at the bottom of the window. In PAVI the status bar said only how many cells were selected. PAVI's SQL has window functions (ADR 0024), but share of total, running totals, change from the previous row and rank took a query written by hand.

## Decision
- **Selection totals:** when two or more cells are selected, the status bar shows the sum and average of the numbers among them and how many there are, e.g. "Sum 1,234.5 · Average 41.15 · 30 numbers". The tooltip adds the minimum, the maximum and the other cells.
  - **What counts:** only integer, float and decimal cells (`types::is_summable`). Dates, text and empty cells are counted apart and don't add up.
  - **Read from memory:** the totals come from the rows already loaded (the page cache, or the result window). If a selected row isn't loaded, no totals are shown rather than partial ones.
  - **Bounded cost:** a selection of more than 100,000 cells (`analysis::MAX_TOTAL_CELLS`) shows none, so a frame never reads more than that. The totals are kept until the selection or the grid's contents change, so each selection is read once.
- **"Analyze, as a SQL query"** in a number column's menu offers four analyses:
  - **Share of total:** `ROUND(x * 100.0 / SUM(x) OVER (), 2)`.
  - **Running total:** `SUM(x) OVER (ORDER BY … ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.
  - **Change from previous row:** `x - LAG(x) OVER (ORDER BY …)`.
  - **Rank, largest first:** `RANK() OVER (ORDER BY x DESC)`.
- **How it runs:** each analysis writes every column of the file plus the new one into the SQL editor and runs it, as Summarize does (ADR 0028). The grid's filter becomes the `WHERE`.
- **Row order:** running totals and changes follow the grid's sort, else the file's first date or timestamp column. With neither, those two items are disabled and say to sort the grid first.

## Consequences
- The quick checks people do in a spreadsheet's status bar and with its fill-down formulas take no SQL. The query is there to change or learn from.
- Totals never read rows from disk, so they cost nothing on large files and are absent for selections reaching rows not loaded yet.
- An analysis reads the file like any window query: a sort when it has an order, and a temporary table.
