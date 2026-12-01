# 0028. Summarize and pivot, written as SQL

- Status: accepted
- Date: 2026-12-01

## Context
A summary table (rows by category, with counts or totals) and a pivot (months down, regions across) are what people reach for first in a spreadsheet. In PAVI, both needed a `GROUP BY` written by hand, and a pivot needed one `CASE` per column. Only "Count values" in a column's menu summarized anything without SQL.

## Decision
- **The Summarize dialog** opens from a toolbar button, or from "Summarize by this column" in a column's menu.
  - **Rows by:** up to three columns (`MAX_ROW_GROUPS`). Dates and timestamps can be grouped by day, week, month (the default), quarter or year, or kept exact.
  - **Show:** up to six values per group: Count rows, or the Sum, Average, Minimum or Maximum of a column. These are the chart's measures (ADR 0026).
  - **Spread a column's values across:** a pivot. The 20 values with the most rows (`MAX_PIVOT_COLUMNS`) become columns, the rest add up to "Other", and an optional "Total" column holds all of them together. A pivot shows one value.
- **The dialog writes SQL; the SQL workspace runs it.** The query goes into the SQL editor and runs as any query does. The result is an ordinary SQL result: it can be sorted, charted, exported, changed or saved, and the query is there to learn from. The SQL engine needs nothing new.
- **A pivot runs in two steps:**
  - first a small `GROUP BY` lists the pivot column's values by rows, largest first, with `LIMIT 21`;
  - then each value becomes `AGG(CASE WHEN CAST(col AS VARCHAR) = 'value' THEN x END)`. Comparing the text the first step read keeps every type exact.
  - Empty cells are `IS NULL`. "Other" rules out each listed value with `<>`, since calculations have no `IN`. The pivot column has the group budget's limit, like any `GROUP BY`.
- **Order:** text rows come largest first (by the first value, or by Total in a pivot); dates and numbers come in order.
- **The grid's filter becomes the query's `WHERE`** (`summarize::filter_sql`), so the summary covers what the grid shows and the SQL says so. A filter with no SQL form (`* contains`, or a `%` or `_` inside a text test) is left out, and the dialog says every row is summarized.
- **Progress:** preparing calculated rows reports progress from the rows read when the scan reports none. The status says "preparing rows" instead of "joining tables", since calculations and window steps prepare rows too.

## Consequences
- A summary or pivot takes a few clicks. The result is plain SQL to adjust, save or chart.
- A pivot reads the file twice (its values, then the summary) and makes one calculation per column. With 20 columns over 5 million rows it takes about 6 s in a release build, under the 32-calculation limit of ADR 0013.
- A pivot shows one value, and there is no total row, only a Total column.
