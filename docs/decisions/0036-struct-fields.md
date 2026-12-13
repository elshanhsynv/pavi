# 0036. Struct fields in filters and SQL

- Status: accepted
- Date: 2026-12-13

## Context
Parquet written by Spark, BigQuery and event pipelines keeps much of its data in struct columns (`payload`, `address`, `geo`). PAVI showed them in the grid and as a tree in the Inspector, but couldn't filter, sort, group or calculate on anything inside them. A filter on a struct column was refused, and SQL read `a.b` only as column `b` of table `a`. The values could be seen but not queried.

## Decision
- **How a field is written:** `column.field`, at any depth (`payload.geo.lat`).
  - **SQL:** also `t.payload.user`, `(payload).user` and `payload['user']`.
  - **Calculations:** a field is a calculation (`Expr::Field`), so it works everywhere a calculation does: SELECT, WHERE, GROUP BY, ORDER BY, HAVING, inside aggregates, and in the Add a column dialog (ADR 0030).
- **Which reading wins:** in SQL, `a.b` names column `b` of table `a` when the query reads a table or alias called `a`. Otherwise it is field `b` of column `a`, as in DuckDB and PostgreSQL.
  - **How it's decided:** while a query is parsed, the parser knows the names its FROM clauses (and those of the queries around it) bring in.
  - **Field names:** matched exactly, else ignoring case when only one field matches, like column names.
- **Filter box:** a name no column has is read as `column.field…`, using the longest start that names a column. A column whose own name contains a dot is still found by that name first.
  - **Statistics:** a test on a field never prunes row groups or pages, never asks a bloom filter, and never counts rows from statistics. Those all hold the struct column's own values, not its fields' (`Comparison::column_index` refuses a field; `Comparison::target` finds it).
  - **Reading:** the scan reads the whole struct column (projection is by top-level column).
- **Nulls:** a field of a null struct is null (`fields::field_values`), whether it is read in a filter or in SQL.
- **One place:** finding a field and reading its values live in `parquet_reader::fields`, shared by filters and calculations.
- **Stack depth:** as in ADR 0030, the new parsing and typing code is kept out of the per-part recursion (`named`, `field_type`, `field_of`).

## Consequences
- **Usable everywhere:** struct data can be filtered, grouped and sorted in the app, in SQL and in `pavi-cli`.
- **Slower outside SELECT:** a SQL query that uses a field outside SELECT is prepared like any calculation outside SELECT (ADR 0013). It reads its columns once into a temporary table before it filters, groups or sorts. The filter box reads the struct column as it scans, so it needs no extra pass.
- **Changed message:** `x.y` in a formula, or in a query that reads no table `x`, now looks for column `x` instead of saying a table name isn't allowed.
- **Not covered yet:** list items, map keys, flattening a struct into columns, and UNNEST. `items[1]` is refused with a message saying so.
