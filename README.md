# Pavi

Pavi is a native desktop explorer for **Parquet** files with a bounded Arrow-based query pipeline.

## Goals

* Open large Parquet files through a fixed background worker pool, as well as CSV, JSON, Arrow/Feather and Excel/OpenDocument workbooks (a sheet at a time) and remote files (HTTPS, S3, GCS, Azure), or a folder of them (with `key=value` partition folders) as one table, each in its own tab
* Virtualized scrolling to any row of very large files (a moving 500,000-row window with a whole-file scrollbar), projected page caching, column resizing, and cell selection
* Filters, SQL (`SELECT [DISTINCT]` / `WHERE` / `GROUP BY` / `HAVING` / `ORDER BY` / `LIMIT`, aggregates including `COUNT(DISTINCT …)`, `MEDIAN`, `QUANTILE_CONT` / `PERCENTILE_CONT … WITHIN GROUP` and `STDDEV` / `VARIANCE`, calculations (`price * qty`, `CASE`, `CAST`, `UPPER`, `REPLACE`, `LEFT` / `RIGHT`, `IF`, `NULLIF`, `FLOOR` / `CEIL`, `GREATEST` / `LEAST`, `POWER`, `YEAR`, `MONTHNAME`, `STRFTIME`, `DATE_TRUNC`, `DATE_DIFF`, `day + INTERVAL '7 days'`, `NOW()` …), aliases, joins between open tabs, subqueries, `UNION [ALL]`, `WITH`, and window functions: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD` and running or moving `SUM` / `AVG` / `COUNT` / `MIN` / `MAX … OVER (PARTITION BY … ORDER BY …)`), and deterministic sorting by up to 8 columns over booleans, numbers, decimals, text, dates, timestamps and times of day (e.g. `FL_DATE >= 2006-02-15`), on files of any size (large sorts spill to temporary files); filters combine tests with `AND` / `OR` and support `IN`, `BETWEEN`, `LIKE`, `starts with`, `ends with`, `IS NULL` and `* contains` (any column), and can be built without typing: tick a column's values, give a range or a date period ("Last 30 days"), or a text test, and take parts away again as chips (e.g. `DEP_DELAY > 60 AND DISTANCE BETWEEN 500 AND 1000`); filtered results stream from a resume cursor, and `ORDER BY … LIMIT n` keeps only the top rows so it works on files of any size
* Dark and light themes (or follow the system); runs on Windows, Linux and macOS
* Totals of the selected cells in the status bar (sum, average, count, minimum and maximum), and one-click share of total, running total, change from the previous row and rank for a number column
* Add a column with a formula (`price * qty`, `IF(amount > 100, 'big', 'small')`, `LEFT(code, 3)`, `MONTHNAME(day)`), checked as you type, with the columns and functions a click away
* Summaries without SQL: rows by up to three columns with counts, sums, averages, minimums or maximums, and pivots (a column's values spread across, the rest as Other, with a Total), written as SQL you can change
* Charts that summarize every row by a group (count, sum, average, minimum or maximum per category, or per day, week, month, quarter or year; the largest groups with the rest as Other; through the grid's filter), or of a SQL query's rows, with several series and PNG/SVG export, whole-file profiles, comparing two tabs, Inspector metadata/statistics, query history, recent files and folders, and a restored session (open tabs and preferences)
* Undo and redo (Ctrl+Z / Ctrl+Y) for filters, sorts and column changes; a Steps menu listing what the view applies, each step removable on its own; and views saved by name, to apply to any file with the same columns
* A SQL editor with highlighting, column-name completion, query history and saved queries
* Find anywhere in the file (the loaded rows first, then the whole file in the background), `* contains text` to filter by text in any column, pinned columns, a whole-row view in the Inspector, and clipboard copy of full values (tab-separated, up to 16 MB)
* Streaming CSV, Parquet, JSON Lines, Arrow and Excel (.xlsx) export for the current source/query/filter result, plus cached selected-row export

## Tech Stack

* Rust
* Apache Arrow
* Apache Parquet
* egui / eframe / egui_extras
* Standard-library threads and bounded channels (no async runtime)

## Project Structure

```text
crates/
├── cli/        # Command-line preview, count and row streaming
├── parquet/    # Parquet data source, caching, decoding, metadata
├── runtime/    # Fixed worker pool and cooperative cancellation
├── query/      # Logical plans, SQL, filters, sorting, aggregates
├── app/        # Native explorer, charts, inspector, sessions, export
└── bench/      # Reproducible performance measurements
```

## Command line

`pavi-cli` (`pavi-cli.exe` in the release zip; `cargo run -p cli --` from source) reads anything the app opens. By default it prints a summary and the first rows as a table; with `--format` it writes only the rows to standard output, for pipelines.

```bash
pavi-cli flights.parquet                                    # summary + first 10 rows
pavi-cli flights.parquet -q -n 50 -c FL_DATE,DEP_DELAY
pavi-cli flights.parquet --count --filter "DEP_DELAY > 60"
pavi-cli flights.parquet --format csv --filter "DEP_DELAY > 60" > late.csv
pavi-cli data/ --format jsonl --offset 1000 --head 100 | jq .
pavi-cli flights.parquet --sort DEP_DELAY:desc --head 20 --filter "DISTANCE > 1000"
pavi-cli flights.parquet --schema --format csv
pavi-cli flights.parquet --stats --columns DEP_DELAY      # min/max per row group, no scan
pavi-cli flights.parquet --profile --format csv           # nulls, distinct, min, max, mean per column
pavi-cli flights.csv -o flights.parquet                   # convert; the file appears when complete
pavi-cli export.txt --input-format csv --delimiter ";" --encoding windows-1252 --all-text
pavi-cli budget.xlsx --sheet "2026" -o budget-2026.parquet      # one sheet of a workbook
pavi-cli flights.parquet --filter "DEP_DELAY > 60" -o late.xlsx
curl -s https://example.com/data.parquet | pavi-cli - --count
pavi-cli flights.parquet --sql "SELECT ORIGIN, COUNT(*), AVG(DEP_DELAY) FROM flights GROUP BY ORIGIN"
pavi-cli flights.parquet --table airports.csv --format csv \
    --sql "SELECT f.FL_DATE, a.name FROM flights AS f JOIN airports AS a ON f.ORIGIN = a.code"
```

`--format` is `table`, `csv`, `tsv`, `jsonl`, `parquet`, `arrow` or `xlsx`. The streamed formats write every row unless `--head` is given, and use the same text as the app's export. `pavi-cli -h` shows the options by group with a few examples; `pavi-cli --help` adds the details, more examples and the exit codes (0 ok, also when the reader stops early; 1 error; 2 invalid arguments).

Tab completion and a manual page come from the program itself (the release archives include them):

```bash
pavi-cli --completions bash > ~/.local/share/bash-completion/completions/pavi-cli
pavi-cli --completions powershell >> $PROFILE         # or zsh, fish, elvish
pavi-cli --man > ~/.local/share/man/man1/pavi-cli.1   # then: man pavi-cli
```

## Current limits

The desktop entry point is in `crates/app/src/main.rs`; application state and background work live in `app.rs`. The `ui/` directory separates the top bar, right-side inspector, virtualized grid, SQL editor, charts, status bar, theme, and shared icon widgets. `ui/spacing.rs` defines the shared `Spacing` scale (0, 2, 4, 8, 12 px) used for gaps and padding. Rows are 24 px high; column type labels and frozen headers can be toggled without disabling virtualization. File properties and cache metrics come from the loaded source.

Pavi deliberately keeps pages, result windows, chart points, history, and export events bounded. Query/filter/export work runs through `Query → Runtime → ParquetSource`; exports stream one result batch at a time to a temporary file before finalization. Grid, CLI, clipboard, CSV export and Inspector statistics share one value formatter (`parquet_reader::value`): ISO dates, RFC 3339 timestamps (with an offset only for time-zone-aware columns), scaled decimals, and dictionary values. CSV supports every non-nested type (binary as `0x` hexadecimal); nested values produce a clear error. Parquet export preserves Arrow batches and schema directly.

