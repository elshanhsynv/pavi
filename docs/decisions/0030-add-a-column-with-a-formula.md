# 0030. Add a column with a formula, and the functions it needs

- Status: accepted
- Date: 2026-12-01

## Context
A spreadsheet user adds a column by typing a formula such as `=B2*C2` or `=LEFT(A2, 3)`. PAVI could calculate new columns (ADR 0013), but only inside a SQL query written by hand. Its calculations also lacked functions spreadsheet users reach for first: LEFT and RIGHT, IF, rounding down and up, the larger of two values, month and weekday names, and a date written as text.

## Decision
- **Add a column dialog:** "Add a column with a formula…" in every column's menu, and a + button in the top bar.
  - **Fields:** a name (at most 64 characters) and a formula (at most 2,000 characters). A formula opened from a column's menu starts with that column's name.
  - **Help a click away:** a Columns menu and a Functions menu (Text, Numbers, Dates, Logic) put a column's name, or a function with example arguments, where the cursor is. Each function has a one-line tooltip.
  - **Checked as it's typed:** the formula is parsed and typed against the file's columns without reading anything (`pavi_query::expr::check`). Under the box it says what the formula gives ("Gives numbers") or what is wrong, and Add column stays disabled until it's right. It's checked again only when the formula changes.
- **How it runs:** like Summarize (ADR 0028) and the column analyses (ADR 0029), the dialog writes a query into the SQL editor and runs it: every column of the file, then `(formula) AS "name"`. The grid's filter becomes the `WHERE` and its sort the `ORDER BY`. A name the file already has (ignoring case) is refused.
- **New functions** in every calculation, in SQL too:
  - **Text:** `LEFT`, `RIGHT`, `LTRIM`, `RTRIM` (and `TRIM(LEADING ' ' FROM x)`), and `POSITION(part IN text)`, also written `STRPOS` or `INSTR`.
  - **Numbers:** `FLOOR`, `CEIL`/`CEILING`, `POWER`/`POW`, `SQRT`, `GREATEST` and `LEAST`. `GREATEST` and `LEAST` pass over NULLs. `SQRT` of a negative number, and a `POWER` too large for a double, give NULL rather than an error.
  - **Logic:** `IF(test, then, else)` (also `IIF`) and `NULLIF(a, b)`. Both are written as `CASE` when parsed, so they follow its type rules.
  - **Dates:** `MONTHNAME`, `DAYNAME`, and `STRFTIME(value, '%Y-%m')` with chrono's specifiers. Names are in English, and dates are read on the column's wall clock, as `DATE_TRUNC` does. The format must be text in the query, at most 64 characters. It is checked before anything is read, and time zone specifiers are refused.
- **Stack depth:** a calculation can be 256 parts deep. Parsing and typing recurse once per part, so the code for the new functions and for SQL's special syntax is kept in functions that aren't inlined into the recursion (`function_form`, `call`, `call_type`).

## Consequences
- Common spreadsheet formulas can be written as formulas, without SQL around them. The query stays in the editor to change, save or learn from.
- `LEFT` and `RIGHT` are now functions, so a query that used them as unknown-function examples gets a different message.

## Later: added columns build on each other
- **When it applies:** while the grid shows the query the dialog wrote, and the SQL editor still holds it unchanged, the next formula can use the columns added before. They appear in its Columns menu and its check.
  - **What ends it:** running other SQL, editing the query, a filter or another file. The next formula then starts from the file again.
  - **By hand:** "Start from the file" does the same.
- **How it's written:** each added column becomes a `WITH` step (`added_1`, `added_2`, …) reading the step before. The first step keeps the grid's filter as its `WHERE`, and the outermost `SELECT` keeps the grid's sort.
  - Each step's rows are written to a temporary table, so stacking costs one pass per column, the same as adding them one at a time.
  - At most 8 columns can be stacked (`formula::MAX_ADDED_COLUMNS`), below `WITH`'s 16 names.
- **Per tab:** the dialog's state, added columns included, now belongs to the tab.

