# 0026. Charts summarize every row by a group

- Status: accepted
- Date: 2026-12-01
- Amends: the charts of data-flows.md §4.8 (charts drew raw rows only)

## Context
A chart drew the rows it was given: up to 16,384 rows of a SQL query or of the grid's loaded rows, one bar or point per row. The questions most people bring to a chart are totals per category and counts per month. Answering them meant writing a `GROUP BY` query in the chart's SQL box first. Without it, a bar chart of a 5-million-row file showed the first few thousand rows as bars, a sample that looks like an answer but isn't one. People who don't write SQL couldn't make a truthful chart.

## Decision
- **A new chart source, "Whole file", is the default.** It has a column to group by and up to six measures: Count rows, Sum, Average, Minimum or Maximum of a column. Each measure is a series.
- **Dates and timestamps** are grouped by day, week (from Monday), month (the default), quarter or year, or kept exact.
- **The app writes the query; the query engine runs it.** `SummaryConfig::query` builds a `GROUP BY` over `dataset` (`DATE_TRUNC` for the dates) and a hidden `COUNT(*)` for the rows covered. It reads every row, through the engine's streaming aggregate and its group budget, as SQL does. The chart gets one row per group, so nothing is sampled.
- **The grid's filter applies.** When the grid shows a filter, the chart reads the tab through it (`Tables::filtered`, new in `pavi_query`), and the status says so.
- **Order and size:**
  - Text groups make bars ordered by the first measure, largest first. The 20 largest are kept by default (1–200, `MAX_TOP_BARS`).
  - With counts and sums, the rest add up to one "Other" bar. Averages, minimums and maximums don't add up, so the rest are left out, and the status says how many groups there were.
  - Dates and numbers keep their order: a line, or bars from the first ones on.
  - Rows with no value in the group column are one "(empty)" bar.
- **Bar labels read as the grid shows the value:** a date is `2024-03-01`, not its day number. Text in any Arrow layout and booleans can be grouped by.
- **Too many groups:** a group column with more different values than the group budget (10,000) stops the chart with a message to pick a column with fewer values, or to group dates by month or year.
- **The old ways stay:** "SQL query" and "Current result" are unchanged, for charts of raw rows (scatter plots, histograms) and for people who write their own query.
- **Default title:** with no title, a summary chart is titled "Sum of amount by region" from its measures and group.
- **Suggested column:** opening a file suggests its first text column as the group, else its first date column.

## Consequences
- The everyday chart (count or total per category, per month) takes three clicks and is exact on files of any size.
- A summary chart costs one aggregate query, like `SELECT … GROUP BY` in the SQL workspace, with the same cancellation and memory bound.
- Histograms and scatter plots of raw values still sample up to 16,384 rows. A whole-file histogram would need the bins computed by the engine, and is left for later.
